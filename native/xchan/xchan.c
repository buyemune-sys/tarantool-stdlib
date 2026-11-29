/*
 * The native part of std.experimental.xchan: channels between the Lua
 * machines of one process, the application threads included
 * (doc/design/threads.md, section 4).
 *
 * Internal and unstable (CONVENTIONS.md, S5): only std/experimental/xchan.lua
 * calls it. It holds bytes only; values are msgpack-encoded and decoded in Lua.
 *
 * Thread safety (N9). The registry of channels by name is the only static
 * state; it is under registry_mu. A channel is under its own mu. Lock order:
 * registry_mu, then a channel's mu. Under a mutex there are only changes of
 * state and moves of pointers to bytes that are ready: no allocation of
 * messages, no Lua, no waiting. pthread_mutex_lock blocks the cord, which is a
 * deliberate exception from Y6; the sections are short and bounded.
 *
 * Notifications (4.1). A channel has two level-triggered signals, fds whose
 * readability follows a predicate: "a get can proceed or the channel is
 * closed" and "a put can proceed or the channel is closed". Only the code
 * that changes a predicate sets or clears its signal, under the channel's
 * mutex. A woken waiter never consumes a signal: it checks the predicate under
 * the mutex and waits again if it lost. A signal is raised only while someone
 * waits for it, as the armed flag of memcached.ipc: a waiter registers and
 * checks the predicate again under the mutex before it parks, so a busy
 * channel costs no system call. After close both signals stay set while
 * anyone waits. The fds are closed only when nothing refers to the channel:
 * waiting operations hold a reference, so no cord is parked on a closed fd.
 *
 * Prior art: memcached.ipc of tarantool-contrib/memcached (memcached/ipc.c),
 * a thread <-> TX request channel on SPSC rings. This module borrows its
 * wakeup on eventfd or a pipe with coio_wait, the armed-style signalling, the
 * registry that luaopen never resets (hot reload neither leaks nor doubles a
 * channel), the ABI version the Lua side checks, and the tagged values. It
 * keeps a mutex and one MPMC queue per channel instead of SPSC rings: any
 * number of Lua machines put and get on a channel found by name, and a
 * message must reach whichever consumer is free, not one chosen when it was
 * put.
 *
 * Lifetime (4.2). refs counts Lua handles and waiting operations, under
 * registry_mu. A handle's __gc does not release it: it defers the release to
 * the next call of this module in the same Lua machine (nothing cross-thread
 * from __gc, 4.5). close seals the channel for everyone; release drops one
 * handle. The registry keeps the open channel of each name; opening a closed
 * name makes a new channel of a new generation.
 */
#define _GNU_SOURCE

#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#if defined(__linux__)
#include <sys/eventfd.h>
#endif

#include <lua.h>
#include <lauxlib.h>
#include <module.h>

#define XCHAN_API __attribute__((visibility("default")))

/* Bumped when the functions or the messages change (xchan.lua checks). */
#define XCHAN_ABI 1

#define HANDLE_MT "std.internal.xchan.handle"
#define DEFERRED_KEY "std.internal.xchan.deferred"

/* {{{ Signals */

struct signal {
	int rfd;
	int wfd;
	bool set;
};

static int
signal_open(struct signal *s)
{
	s->set = false;
#if defined(__linux__)
	int fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
	if (fd < 0)
		return -1;
	s->rfd = s->wfd = fd;
#else
	int p[2];
	if (pipe(p) != 0)
		return -1;
	for (int i = 0; i < 2; i++) {
		int fl = fcntl(p[i], F_GETFL);
		if (fl < 0 || fcntl(p[i], F_SETFL, fl | O_NONBLOCK) != 0 ||
		    fcntl(p[i], F_SETFD, FD_CLOEXEC) != 0) {
			close(p[0]);
			close(p[1]);
			return -1;
		}
	}
	s->rfd = p[0];
	s->wfd = p[1];
#endif
	return 0;
}

static void
signal_close(struct signal *s)
{
	close(s->rfd);
	if (s->wfd != s->rfd)
		close(s->wfd);
}

/* Under the channel's mutex. Non-blocking: cannot hang under the mutex. */
static void
signal_raise(struct signal *s)
{
	if (s->set)
		return;
#if defined(__linux__)
	uint64_t one = 1;
	ssize_t r = write(s->wfd, &one, sizeof(one));
#else
	char one = 1;
	ssize_t r = write(s->wfd, &one, 1);
#endif
	(void)r;
	s->set = true;
}

/* Under the channel's mutex. */
static void
signal_lower(struct signal *s)
{
	if (!s->set)
		return;
#if defined(__linux__)
	uint64_t v;
	ssize_t r = read(s->rfd, &v, sizeof(v));
	(void)r;
#else
	char buf[64];
	while (read(s->rfd, buf, sizeof(buf)) > 0) {
	}
#endif
	s->set = false;
}

/* }}} */

/* {{{ Channels */

struct msg {
	struct msg *next;
	/* The tag of the value, set and read by xchan.lua. */
	int tag;
	size_t len;
	char data[];
};

struct chan {
	pthread_mutex_t mu;
	/* The registry: under registry_mu. */
	struct chan *reg_next;
	bool registered;
	int refs;
	/* Immutable after creation. */
	char *name;
	uint64_t generation;
	size_t size;
	size_t max_message;
	size_t max_bytes;
	/* Under mu. */
	struct msg *head;
	struct msg *tail;
	size_t count;
	size_t bytes;
	size_t pending;
	bool closed;
	int get_waiters;
	int put_waiters;
	struct signal can_get;
	struct signal can_put;
};

static pthread_mutex_t registry_mu = PTHREAD_MUTEX_INITIALIZER;
static struct chan *registry;
static uint64_t next_generation = 1;

/* Under c->mu. */
static bool
chan_can_get(const struct chan *c)
{
	return c->count > 0 || c->closed;
}

static bool
chan_can_put(const struct chan *c)
{
	return c->count < c->size || c->closed;
}

/*
 * Under c->mu: a signal is lowered when its predicate is false, raised when
 * it is true and someone waits for it.
 */
static void
chan_update_signals(struct chan *c)
{
	if (!chan_can_get(c))
		signal_lower(&c->can_get);
	else if (c->get_waiters > 0)
		signal_raise(&c->can_get);
	if (!chan_can_put(c))
		signal_lower(&c->can_put);
	else if (c->put_waiters > 0)
		signal_raise(&c->can_put);
}

static void
chan_destroy(struct chan *c)
{
	struct msg *m = c->head;
	while (m != NULL) {
		struct msg *next = m->next;
		free(m);
		m = next;
	}
	signal_close(&c->can_get);
	signal_close(&c->can_put);
	pthread_mutex_destroy(&c->mu);
	free(c->name);
	free(c);
}

enum open_status { OPEN_OK, OPEN_MISMATCH, OPEN_FAILED };

struct chan_params {
	size_t size;
	size_t max_message;
	size_t max_bytes;
};

/* Under registry_mu: the parameters of a live channel, for a mismatch. */
static void
chan_params_of(const struct chan *c, struct chan_params *p)
{
	p->size = c->size;
	p->max_message = c->max_message;
	p->max_bytes = c->max_bytes;
}

static enum open_status
chan_open(const char *name, size_t size, size_t max_message, size_t max_bytes,
	  struct chan **out, struct chan_params *found)
{
	pthread_mutex_lock(&registry_mu);
	for (struct chan *c = registry; c != NULL; c = c->reg_next) {
		if (strcmp(c->name, name) != 0)
			continue;
		if (c->size != size || c->max_message != max_message ||
		    c->max_bytes != max_bytes) {
			chan_params_of(c, found);
			pthread_mutex_unlock(&registry_mu);
			return OPEN_MISMATCH;
		}
		*out = c;
		c->refs++;
		pthread_mutex_unlock(&registry_mu);
		return OPEN_OK;
	}
	pthread_mutex_unlock(&registry_mu);

	/* A new channel is made outside the registry lock. */
	struct chan *c = calloc(1, sizeof(*c));
	if (c == NULL)
		return OPEN_FAILED;
	c->name = strdup(name);
	if (c->name == NULL || signal_open(&c->can_get) != 0) {
		free(c->name);
		free(c);
		return OPEN_FAILED;
	}
	if (signal_open(&c->can_put) != 0) {
		signal_close(&c->can_get);
		free(c->name);
		free(c);
		return OPEN_FAILED;
	}
	pthread_mutex_init(&c->mu, NULL);
	c->size = size;
	c->max_message = max_message;
	c->max_bytes = max_bytes;
	c->refs = 1;
	chan_update_signals(c);

	pthread_mutex_lock(&registry_mu);
	/* Another thread may have opened the name meanwhile. */
	for (struct chan *o = registry; o != NULL; o = o->reg_next) {
		if (strcmp(o->name, name) != 0)
			continue;
		enum open_status st = OPEN_MISMATCH;
		if (o->size == size && o->max_message == max_message &&
		    o->max_bytes == max_bytes) {
			o->refs++;
			*out = o;
			st = OPEN_OK;
		} else {
			chan_params_of(o, found);
		}
		pthread_mutex_unlock(&registry_mu);
		chan_destroy(c);
		return st;
	}
	c->generation = next_generation++;
	c->registered = true;
	c->reg_next = registry;
	registry = c;
	pthread_mutex_unlock(&registry_mu);
	*out = c;
	return OPEN_OK;
}

/* Under registry_mu. */
static void
registry_remove(struct chan *c)
{
	if (!c->registered)
		return;
	struct chan **p = &registry;
	while (*p != c)
		p = &(*p)->reg_next;
	*p = c->reg_next;
	c->registered = false;
}

static void
chan_ref(struct chan *c)
{
	pthread_mutex_lock(&registry_mu);
	c->refs++;
	pthread_mutex_unlock(&registry_mu);
}

static void
chan_unref(struct chan *c)
{
	pthread_mutex_lock(&registry_mu);
	bool last = --c->refs == 0;
	if (last)
		registry_remove(c);
	pthread_mutex_unlock(&registry_mu);
	if (last)
		chan_destroy(c);
}

/* Seal the channel for everyone: no new puts, the rest can be read. */
static void
chan_close(struct chan *c)
{
	pthread_mutex_lock(&registry_mu);
	registry_remove(c);
	pthread_mutex_unlock(&registry_mu);
	pthread_mutex_lock(&c->mu);
	c->closed = true;
	chan_update_signals(c);
	pthread_mutex_unlock(&c->mu);
}

enum put_status { PUT_OK, PUT_FULL, PUT_CLOSED, PUT_OVERFLOW, PUT_TOO_LARGE };

/* Account `len` bytes of a put in the budget, whether it waits or not. */
static enum put_status
chan_reserve(struct chan *c, size_t len)
{
	if (len > c->max_message)
		return PUT_TOO_LARGE;
	enum put_status st = PUT_OK;
	pthread_mutex_lock(&c->mu);
	if (c->closed)
		st = PUT_CLOSED;
	else if (c->bytes + c->pending + len > c->max_bytes)
		st = PUT_OVERFLOW;
	else
		c->pending += len;
	pthread_mutex_unlock(&c->mu);
	return st;
}

static void
chan_unreserve(struct chan *c, size_t len)
{
	pthread_mutex_lock(&c->mu);
	c->pending -= len;
	pthread_mutex_unlock(&c->mu);
}

/* Enqueue a reserved message. Bytes never block a reserved put: the
 * budget already counts them; only the number of messages does. */
static enum put_status
chan_put_try(struct chan *c, struct msg *m)
{
	enum put_status st;
	pthread_mutex_lock(&c->mu);
	if (c->closed) {
		st = PUT_CLOSED;
	} else if (c->count >= c->size) {
		st = PUT_FULL;
	} else {
		m->next = NULL;
		if (c->tail != NULL)
			c->tail->next = m;
		else
			c->head = m;
		c->tail = m;
		c->count++;
		c->pending -= m->len;
		c->bytes += m->len;
		chan_update_signals(c);
		st = PUT_OK;
	}
	pthread_mutex_unlock(&c->mu);
	return st;
}

enum get_status { GET_OK, GET_EMPTY, GET_CLOSED };

static enum get_status
chan_get_try(struct chan *c, struct msg **out)
{
	enum get_status st;
	pthread_mutex_lock(&c->mu);
	struct msg *m = c->head;
	if (m != NULL) {
		c->head = m->next;
		if (c->head == NULL)
			c->tail = NULL;
		c->count--;
		c->bytes -= m->len;
		chan_update_signals(c);
		*out = m;
		st = GET_OK;
	} else {
		st = c->closed ? GET_CLOSED : GET_EMPTY;
	}
	pthread_mutex_unlock(&c->mu);
	return st;
}

/*
 * Wait until a get (or a put) can proceed, the timeout passes or the fiber
 * is woken. Registers, then checks the predicate again under the mutex
 * before it parks: a predicate made true before the registration is seen
 * here, one made true after it raises the signal. The operation holds a
 * reference, so the fd stays open while it is parked. It does not consume
 * the signal.
 */
static int
chan_wait(struct chan *c, bool for_get, double timeout)
{
	chan_ref(c);
	pthread_mutex_lock(&c->mu);
	if (for_get ? chan_can_get(c) : chan_can_put(c)) {
		pthread_mutex_unlock(&c->mu);
		chan_unref(c);
		return COIO_READ;
	}
	if (for_get)
		c->get_waiters++;
	else
		c->put_waiters++;
	int fd = for_get ? c->can_get.rfd : c->can_put.rfd;
	pthread_mutex_unlock(&c->mu);
	int events = coio_wait(fd, COIO_READ, timeout);
	pthread_mutex_lock(&c->mu);
	if (for_get)
		c->get_waiters--;
	else
		c->put_waiters--;
	pthread_mutex_unlock(&c->mu);
	chan_unref(c);
	return events;
}

/* }}} */

/* {{{ Lua */

struct handle {
	struct chan *c;
	bool released;
};

/*
 * Release the handles whose __gc ran in this Lua machine. A fresh list is
 * installed before the old one is walked, so a __gc that runs meanwhile
 * (any allocation may run one) appends to the fresh list, not the old.
 */
static void
drain_deferred(lua_State *L)
{
	lua_getfield(L, LUA_REGISTRYINDEX, DEFERRED_KEY);
	int n = (int)lua_objlen(L, -1);
	if (n == 0) {
		lua_pop(L, 1);
		return;
	}
	lua_newtable(L);
	lua_setfield(L, LUA_REGISTRYINDEX, DEFERRED_KEY);
	for (int i = 1; i <= n; i++) {
		lua_rawgeti(L, -1, i);
		struct chan *c = (struct chan *)lua_touserdata(L, -1);
		lua_pop(L, 1);
		if (c != NULL)
			chan_unref(c);
	}
	lua_pop(L, 1);
}

static struct handle *
check_handle(lua_State *L)
{
	struct handle *h = (struct handle *)luaL_checkudata(L, 1, HANDLE_MT);
	if (h->released)
		luaL_error(L, "std.internal.xchan: the handle is released");
	return h;
}

static size_t
check_size(lua_State *L, int idx)
{
	lua_Number n = luaL_checknumber(L, idx);
	if (!(n >= 1 && n <= (lua_Number)SIZE_MAX / 2))
		luaL_error(L, "std.internal.xchan: bad size argument #%d", idx);
	return (size_t)n;
}

/* open(name, size, max_message, max_bytes) -> handle, generation
 * | nil, 'mismatch', size, max_message, max_bytes | nil, 'failed' */
static int
l_open(lua_State *L)
{
	const char *name = luaL_checkstring(L, 1);
	size_t size = check_size(L, 2);
	size_t max_message = check_size(L, 3);
	size_t max_bytes = check_size(L, 4);
	drain_deferred(L);
	struct handle *h = (struct handle *)lua_newuserdata(L, sizeof(*h));
	h->c = NULL;
	h->released = true;
	luaL_getmetatable(L, HANDLE_MT);
	lua_setmetatable(L, -2);
	struct chan *c = NULL;
	struct chan_params found;
	enum open_status st = chan_open(name, size, max_message, max_bytes,
					&c, &found);
	if (st == OPEN_FAILED) {
		lua_pushnil(L);
		lua_pushstring(L, "failed");
		return 2;
	}
	if (st == OPEN_MISMATCH) {
		lua_pushnil(L);
		lua_pushstring(L, "mismatch");
		lua_pushnumber(L, (lua_Number)found.size);
		lua_pushnumber(L, (lua_Number)found.max_message);
		lua_pushnumber(L, (lua_Number)found.max_bytes);
		return 5;
	}
	h->c = c;
	h->released = false;
	lua_pushnumber(L, (lua_Number)c->generation);
	return 2;
}

/* reserve(h, tag, bytes) -> 'ok', message | 'closed' | 'overflow' | 'too_large' */
static int
l_reserve(lua_State *L)
{
	struct handle *h = check_handle(L);
	int tag = (int)luaL_checkinteger(L, 2);
	size_t len;
	const char *data = luaL_checklstring(L, 3, &len);
	drain_deferred(L);
	struct chan *c = h->c;
	if (len > c->max_message) {
		lua_pushstring(L, "too_large");
		return 1;
	}
	struct msg *m = malloc(sizeof(*m) + len);
	if (m == NULL)
		return luaL_error(L, "std.internal.xchan: out of memory");
	m->next = NULL;
	m->tag = tag;
	m->len = len;
	memcpy(m->data, data, len);
	enum put_status st = chan_reserve(c, len);
	if (st != PUT_OK) {
		free(m);
		lua_pushstring(L, st == PUT_CLOSED ? "closed" : "overflow");
		return 1;
	}
	lua_pushstring(L, "ok");
	lua_pushlightuserdata(L, m);
	return 2;
}

/* put_try(h, message) -> 'ok' | 'full' | 'closed' */
static int
l_put_try(lua_State *L)
{
	struct handle *h = check_handle(L);
	luaL_checktype(L, 2, LUA_TLIGHTUSERDATA);
	struct msg *m = (struct msg *)lua_touserdata(L, 2);
	enum put_status st = chan_put_try(h->c, m);
	lua_pushstring(L, st == PUT_OK ? "ok" : st == PUT_FULL ? "full" : "closed");
	return 1;
}

/* unreserve(h, message): give up a reserved put. */
static int
l_unreserve(lua_State *L)
{
	struct handle *h = check_handle(L);
	luaL_checktype(L, 2, LUA_TLIGHTUSERDATA);
	struct msg *m = (struct msg *)lua_touserdata(L, 2);
	chan_unreserve(h->c, m->len);
	free(m);
	return 0;
}

/* get_try(h) -> 'ok', tag, bytes | 'empty' | 'closed' */
static int
l_get_try(lua_State *L)
{
	struct handle *h = check_handle(L);
	drain_deferred(L);
	struct msg *m = NULL;
	enum get_status st = chan_get_try(h->c, &m);
	if (st != GET_OK) {
		lua_pushstring(L, st == GET_EMPTY ? "empty" : "closed");
		return 1;
	}
	lua_pushstring(L, "ok");
	lua_pushinteger(L, m->tag);
	lua_pushlstring(L, m->data, m->len);
	free(m);
	return 3;
}

/* wait(h, for_get, timeout) -> events */
static int
l_wait(lua_State *L)
{
	struct handle *h = check_handle(L);
	bool for_get = lua_toboolean(L, 2);
	double timeout = luaL_checknumber(L, 3);
	int events = chan_wait(h->c, for_get, timeout);
	lua_pushinteger(L, events);
	return 1;
}

static int
l_close(lua_State *L)
{
	struct handle *h = check_handle(L);
	chan_close(h->c);
	return 0;
}

/* release(h): idempotent. */
static int
l_release(lua_State *L)
{
	struct handle *h = (struct handle *)luaL_checkudata(L, 1, HANDLE_MT);
	if (!h->released) {
		h->released = true;
		chan_unref(h->c);
		h->c = NULL;
	}
	return 0;
}

/* state(h) -> closed, count, bytes, pending, waiters, generation */
static int
l_state(lua_State *L)
{
	struct handle *h = check_handle(L);
	struct chan *c = h->c;
	pthread_mutex_lock(&c->mu);
	bool closed = c->closed;
	size_t count = c->count, bytes = c->bytes, pending = c->pending;
	int waiters = c->get_waiters + c->put_waiters;
	pthread_mutex_unlock(&c->mu);
	lua_pushboolean(L, closed);
	lua_pushnumber(L, (lua_Number)count);
	lua_pushnumber(L, (lua_Number)bytes);
	lua_pushnumber(L, (lua_Number)pending);
	lua_pushinteger(L, waiters);
	lua_pushnumber(L, (lua_Number)c->generation);
	return 6;
}

/* __gc: defer the release to the next call in this Lua machine. */
static int
l_gc(lua_State *L)
{
	struct handle *h = (struct handle *)lua_touserdata(L, 1);
	if (h == NULL || h->released)
		return 0;
	h->released = true;
	lua_getfield(L, LUA_REGISTRYINDEX, DEFERRED_KEY);
	if (lua_istable(L, -1)) {
		lua_pushlightuserdata(L, h->c);
		lua_rawseti(L, -2, (int)lua_objlen(L, -2) + 1);
	}
	lua_pop(L, 1);
	h->c = NULL;
	return 0;
}

/* drain(): release the handles collected so far; for tests. */
static int
l_drain(lua_State *L)
{
	drain_deferred(L);
	return 0;
}

XCHAN_API int
luaopen_std_internal_xchan(lua_State *L)
{
	if (luaL_newmetatable(L, HANDLE_MT)) {
		lua_pushcfunction(L, l_gc);
		lua_setfield(L, -2, "__gc");
		lua_pushstring(L, "std.internal.xchan.handle");
		lua_setfield(L, -2, "__metatable");
	}
	lua_pop(L, 1);
	lua_getfield(L, LUA_REGISTRYINDEX, DEFERRED_KEY);
	if (!lua_istable(L, -1)) {
		lua_pop(L, 1);
		lua_newtable(L);
		lua_setfield(L, LUA_REGISTRYINDEX, DEFERRED_KEY);
	} else {
		lua_pop(L, 1);
	}
	static const struct luaL_Reg funcs[] = {
		{"open", l_open},
		{"reserve", l_reserve},
		{"put_try", l_put_try},
		{"unreserve", l_unreserve},
		{"get_try", l_get_try},
		{"wait", l_wait},
		{"close", l_close},
		{"release", l_release},
		{"state", l_state},
		{"drain", l_drain},
		{NULL, NULL},
	};
	lua_newtable(L);
	luaL_register(L, NULL, funcs);
	lua_pushinteger(L, XCHAN_ABI);
	lua_setfield(L, -2, "abi");
	return 1;
}

/* }}} */
