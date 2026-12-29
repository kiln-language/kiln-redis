// A Redis client: RESP3 (RESP2 for older servers), TLS, pipelines, transactions and
// publish/subscribe.
//
//     db: Redis = Redis.connect("redis://:secret@127.0.0.1:6379/0")?;
//     db.set("greeting", "hello")?;
//     v: Option<String> = db.get("greeting")?;
//     db.command("ZADD", "scores", 12.5, "ann")?;          // any command, any arguments
//
// Every argument of a command goes to the server as a string of its own, with its length, so no
// value can turn into another command. Arguments may be anything `print` takes: str, String,
// numbers, bool. They are binary safe.
//
// Many commands, one round trip:
//
//     p: RedisPipeline;
//     for i in 0..1000 { p.command("SET", i, i * i); }
//     r: Vec<RedisReply> = db.send(&p)?;                   // one reply per command
//
// A transaction is a pipeline run between MULTI and EXEC. None means a watched key changed:
//
//     db.watch("balance")?;
//     t: RedisPipeline;
//     t.command("DECRBY", "balance", 10);
//     done: Option<Vec<RedisReply>> = db.exec(&t)?;
//     if (done.isNone()) { /* try again */ }
//
// Listening takes a connection of its own:
//
//     s: RedisSubscriber = RedisSubscriber.connect("redis://127.0.0.1")?;
//     s.subscribe("news")?;
//     match s.receive(5 * NS_PER_SEC)? { Some(m) { println("{}: {}", m.channel, m.payload); } None { } }
//
// Times are in nanoseconds. Where a time limit is taken, 0 is the default and `NO_LIMIT` is none.
//
// Errors. A server's error reply (`kind` Server) leaves the connection usable, and so do Usage and
// Unexpected. Anything else that goes wrong on the wire (cut, silence, a reply that is not RESP or
// too large) closes it, and every later call says why: a late reply could otherwise be taken for
// the answer to the next command. A connection belongs to one thread at a time.
//
// `rediss://` checks the server's certificate against the system's roots, or `RedisOptions.roots`.
#include <stdlib::{core, sys, string, vec, option, result, chars, fmt, float, map, net, tls, trust, url, time, connection}>

// Commands of a pipeline are written together up to this much, then their replies are read, so
// that neither side can fill the other's buffers while both are writing.
local BATCH: long = 32768;
local LINE_MAX: long = 65536;               // a status, error or number line
local PUSHES_KEPT: long = 1000;             // unread pushes; older ones are dropped
local COST: long = 64;                      // what one value counts for against `maxReply`

// What went wrong. More kinds may be added.
@open pub enum RedisErrorKind: long {
    Server,             // an error reply to a command
    Connection,         // could not connect, or the connection broke or was closed
    Tls,                // TLS was not set up or failed; `tls` says why
    Login,              // the server refused the user or password, or wants one
    Timeout,            // a time limit ran out
    Protocol,           // the server sent what is not RESP, or replies nobody asked for
    Usage,              // the call was refused before anything was sent
    Unexpected,         // a reply that is not what the typed command expects
    TooLarge            // a reply over `maxReply`, `maxDepth` or the longest line
}

// Why a call failed. It prints as "redis: " and `message`, whose wording may change.
pub struct RedisError {
    kind: RedisErrorKind,
    message: String,
    os: Option<OsError>,            // what the system refused
    tls: Option<TlsError>           // what TLS reported
}

methods RedisError for Display {
    display &self w:Write -> void { writeTo(w, "redis: {}", self.message); }
}
methods RedisError {
    // The first word of the server's error, such as `WRONGTYPE`, `MOVED` or `NOAUTH`; None when
    // the error did not come from the server
    code &self -> Option<String> {
        if (self.kind != RedisErrorKind.Server && self.kind != RedisErrorKind.Login) { return Option.None; }
        unsafe {
            m: str = self.message.view();
            return Option.Some(String.of(m[..m.find(" ").unwrapOr(m.len)]));
        }
    }
}

local failure kind:RedisErrorKind message:str -> RedisError {
    return RedisError { kind: kind, message: String.of(message), os: Option.None, tls: Option.None };
}

// A failure of the connection underneath, with what it knows
local carried why:&ConnectionError message:str -> RedisError {
    e: RedisError = failure(RedisErrorKind.Connection, message);
    match why.kind {
        Timeout { e.kind = RedisErrorKind.Timeout; }
        Tls { e.kind = RedisErrorKind.Tls; }
        TooLong { e.kind = RedisErrorKind.TooLarge; }
        Malformed { e.kind = RedisErrorKind.Protocol; }
        _ { }
    }
    match why.os {
        Some(os) { if (os.kind() == OsErrorKind.TimedOut || os.kind() == OsErrorKind.WouldBlock) { e.kind = RedisErrorKind.Timeout; } }
        None { }
    }
    e.os = why.os;
    match why.tls { Some(t) { e.tls = Option.Some(t.clone()); } None { } }
    return e;
}

// ─── replies ────────────────────────────────────────────────────────────────

// What a server sends. A Map holds key, value, key, value. `Attributed` is a reply that came with
// attributes (RESP3): the value first, then the attributes' keys and values. The methods look
// through the attributes to the value. More kinds may be added.
@open pub enum RedisReply {
    Nil,
    Simple(String),
    Error(String),
    Int(long),
    Text(String),                   // a bulk string: any bytes
    Double(f64),
    Bool(bool),
    BigNumber(String),
    Verbatim(String, String),       // format ("txt", "mkd") and text
    Array(Vec<RedisReply>),
    Map(Vec<RedisReply>),
    Set(Vec<RedisReply>),
    Push(Vec<RedisReply>),
    Attributed(Vec<RedisReply>)
}

// `new` is Nil.
methods RedisReply for Default { new -> RedisReply { return RedisReply.Nil; } }

methods RedisReply {
    // Whether it is Nil, which is how a server says there is no such thing
    isNil &self -> bool {
        match self {
            Nil { return true; }
            Attributed(v) { return v.at(0).isNil(); }
            _ { return false; }
        }
    }
    // Whether it is an error reply, as `send` and `exec` leave in a failed command's place
    isError &self -> bool {
        match self {
            Error(_) { return true; }
            Attributed(v) { return v.at(0).isError(); }
            _ { return false; }
        }
    }
    // The bytes of a string of any kind, or of an error; None for anything else
    asString &self -> Option<String> {
        match self {
            Simple(s) { return Option.Some(s.clone()); }
            Error(s) { return Option.Some(s.clone()); }
            Text(s) { return Option.Some(s.clone()); }
            BigNumber(s) { return Option.Some(s.clone()); }
            Verbatim(_, s) { return Option.Some(s.clone()); }
            Attributed(v) { return v.at(0).asString(); }
            _ { return Option.None; }
        }
    }
    // An integer, or a string that is one; None for anything else
    asLong &self -> Option<long> {
        match self {
            Int(n) { return Option.Some(n); }
            Text(s) { unsafe { return s.view().parseLong(); } }
            Simple(s) { unsafe { return s.view().parseLong(); } }
            Attributed(v) { return v.at(0).asLong(); }
            _ { return Option.None; }
        }
    }
    // A double, an integer, or a string that is a number ("inf" and "-inf" too); None for
    // anything else
    asF64 &self -> Option<f64> {
        match self {
            Double(d) { return Option.Some(d); }
            Int(n) { return Option.Some(n as f64); }
            Text(s) { unsafe { return f64.parse(s.view()); } }
            Attributed(v) { return v.at(0).asF64(); }
            _ { return Option.None; }
        }
    }
    // A boolean, or the 0 or 1 that RESP2 sends for one; None for anything else
    asBool &self -> Option<bool> {
        match self {
            Bool(b) { return Option.Some(b); }
            Int(n) { if (n == 0 || n == 1) { return Option.Some(n == 1); } return Option.None; }
            Attributed(v) { return v.at(0).asBool(); }
            _ { return Option.None; }
        }
    }
    // Elements of an array, set or push; pairs of a map; 0 for anything else
    len &self -> long {
        match self {
            Array(v) { return v.len(); }
            Set(v) { return v.len(); }
            Push(v) { return v.len(); }
            Map(v) { return v.len() / 2; }
            Attributed(v) { return v.at(0).len(); }
            _ { return 0; }
        }
    }
    // The elements (a map's keys and values in turn), or an empty list; the reply is used up
    intoItems self -> Vec<RedisReply> {
        none: Vec<RedisReply>;
        match self {
            Array(v) { return v; }
            Set(v) { return v; }
            Push(v) { return v; }
            Map(v) { return v; }
            Attributed(v) {
                if (v.len() == 0) { return none; }
                first: RedisReply = v.removeAt(0);
                return first.intoItems();
            }
            _ { return none; }
        }
    }
}

local showItems w:Write items:&Vec<RedisReply> open:char close:char -> void {
    writeTo(w, "{}", open);
    for i in 0..items.len() {
        if (i > 0) { writeTo(w, ", "); }
        items.at(i).display(w);
    }
    writeTo(w, "{}", close);
}
// The reply for a person to read; the form may change.
methods RedisReply for Display {
    display &self w:Write -> void {
        match self {
            Nil { writeTo(w, "(nil)"); }
            Simple(s) { writeTo(w, "{}", s); }
            Error(s) { writeTo(w, "(error) {}", s); }
            Int(n) { writeTo(w, "{}", n); }
            Text(s) { writeTo(w, "\"{}\"", s); }
            Double(d) { writeTo(w, "{}", d); }
            Bool(b) { writeTo(w, "{}", b); }
            BigNumber(s) { writeTo(w, "{}", s); }
            Verbatim(_, s) { writeTo(w, "{}", s); }
            Array(v) { showItems(w, v, '[', ']'); }
            Map(v) { showItems(w, v, '{', '}'); }
            Set(v) { showItems(w, v, '(', ')'); }
            Push(v) { showItems(w, v, '<', '>'); }
            Attributed(v) { if (v.len() > 0) { v.at(0).display(w); } }
        }
    }
}

// The value itself, without the attributes that may have come with it
local bare sink v:RedisReply -> RedisReply {
    match v {
        Attributed(items) {
            if (items.len() == 0) { return RedisReply.Nil; }
            return items.removeAt(0);
        }
        _ { }
    }
    return v;
}

local scored member:&RedisReply score:&RedisReply -> Option<(String, f64)> {
    m: Option<String> = member.asString();
    d: Option<f64> = score.asF64();
    if (m.isNone() || d.isNone()) { return Option.None; }
    return Option.Some((m.unwrap(), d.unwrap()));
}
local isPush r:&RedisReply -> bool {
    match r {
        Push(_) { return true; }
        Attributed(v) { return v.len() > 0 && isPush(v.at(0)); }
        _ { return false; }
    }
}

// ─── commands out ───────────────────────────────────────────────────────────

local lengthLine inout out:String mark:char n:long -> void {
    out.push(mark);
    out.pushLong(n);
    out.pushStr("\r\n");
}
// This computer by name or address. A name that only begins like 127.0.0.1 does not count.
local isLoopback host:str -> bool {
    if (host.eqNoCase("localhost") || host == "::1" || host == "[::1]") { return true; }
    if (!host.startsWith("127.")) { return false; }
    for i in 0..host.len { if (!host[i].isDigit() && host[i] != '.') { return false; } }
    return true;
}

// Why a command cannot be sent, or "". `name` is its first argument and `from` where it starts in
// `out`. Commands that change what the replies mean would leave the two sides out of step.
local forbidden name:&String out:&String from:long -> str {
    unsafe {
        n: str = name.view();
        if (n.len == 0) { return "an empty command"; }
        if (n.eqNoCase("multi") || n.eqNoCase("exec") || n.eqNoCase("discard")) { return "exec sends MULTI and EXEC itself: put the commands in a pipeline"; }
        if (n.eqNoCase("subscribe") || n.eqNoCase("psubscribe") || n.eqNoCase("ssubscribe") || n.eqNoCase("unsubscribe")
            || n.eqNoCase("punsubscribe") || n.eqNoCase("sunsubscribe")) { return "use a RedisSubscriber to subscribe"; }
        if (n.eqNoCase("monitor") || n.eqNoCase("sync") || n.eqNoCase("psync")) { return "this command streams replies, which this client does not read"; }
        if (n.eqNoCase("hello") || n.eqNoCase("reset")) { return "HELLO and RESET would change the protocol, the login and the database under this connection: open another one"; }
        if (n.eqNoCase("client")) {
            r: String = String.of(out.view()[from..]);
            r.makeLower();
            if (r.contains("\r\n$5\r\nreply\r\n")) { return "CLIENT REPLY would leave commands without replies"; }
        }
    }
    return "";
}

// Appends one command, `head` followed by `tail`, to `out`, and says why it cannot be sent, or ""
local encode inout out:String head:[any] tail:[any] -> str {
    from: long = out.len();
    lengthLine(&out, '*', head.len + tail.len);
    name: String;
    arg: String;
    for i in 0..head.len + tail.len {
        arg.clear();
        if (i < head.len) { writeArgs(arg, "{}", head[i..i + 1]); }
        else { writeArgs(arg, "{}", tail[i - head.len..i - head.len + 1]); }
        if (i == 0) { name.pushString(arg); }
        lengthLine(&out, '$', arg.len());
        out.pushString(arg);
        out.pushStr("\r\n");
    }
    return forbidden(&name, &out, from);
}

// Commands to be sent together with `send` or `exec`. It can be sent more than once. A command
// that can't be sent (empty, MULTI, SUBSCRIBE and the like) makes the whole send a Usage error.
pub struct RedisPipeline {
    pkg out: String,
    pkg ends: Vec<long>,            // where each command ends in `out`
    pkg bad: str                    // why one of them cannot be sent, or ""
}

// `new` is an empty pipeline.
methods RedisPipeline for Default { new -> RedisPipeline { return RedisPipeline { bad: "" }; } }

methods RedisPipeline {
    // Adds one command: its name and then its arguments
    command &self parts:...any -> void {
        why: str = encode(&self.out, parts, parts[..0]);
        if (why.len > 0) { self.bad = why; }
        self.ends.push(self.out.len());
    }
    // Adds one command whose name and arguments are in a list
    commandList &self args:&Vec<String> -> void {
        from: long = self.out.len();
        lengthLine(&self.out, '*', args.len());
        for a in args {
            lengthLine(&self.out, '$', a.len());
            self.out.pushString(a);
            self.out.pushStr("\r\n");
        }
        name: String;
        if (args.len() > 0) { name = args.at(0).clone(); }
        why: str = forbidden(&name, &self.out, from);
        if (why.len > 0) { self.bad = why; }
        self.ends.push(self.out.len());
    }
    // How many commands it holds
    len &self -> long { return self.ends.len(); }
    // Empties it
    clear &self -> void { self.out.clear(); self.ends.clear(); self.bad = ""; }
}

// ─── options ────────────────────────────────────────────────────────────────

// How to connect. A field left at 0, "" or None means the default.
pub struct RedisOptions {
    host: String,                       // "" is 127.0.0.1
    port: long,                         // 0 is 6379
    user: String, password: String,     // AUTH, when either is set; sent as their bytes are
    db: long,                           // SELECT, when not 0
    tls: bool,
    roots: Option<TrustStore>,          // whom to believe over TLS; None for the system's
    connectTimeout: long,               // to connect, shake hands and log in; 0 is 5 seconds
    timeout: long,                      // for one reply to arrive whole; 0 is 10 seconds
    maxReply: long,                     // bytes one reply may hold, counting 64 for each value in it; 0 is 600 MiB
    maxDepth: long,                     // how deep arrays may nest; 0 is 128
    clientName: String,                 // the name the server lists this connection under
    protocol: long,                     // 0 or 3, falling back to 2 on a server without HELLO; 2 to start with 2
    allowCleartext: bool                // send the password without TLS to another computer
}

// `new` is a plain connection to 127.0.0.1:6379 with the default limits.
methods RedisOptions for Default {
    new -> RedisOptions {
        return RedisOptions { host: String.of("127.0.0.1"), port: 6379, db: 0, tls: false, roots: Option.None,
            connectTimeout: 5 * NS_PER_SEC, timeout: 10 * NS_PER_SEC, maxReply: 600 << 20, maxDepth: 128, protocol: 3, allowCleartext: false };
    }
}

local orElse n:long otherwise:long -> long { if (n <= 0) { return otherwise; } return n; }

methods RedisOptions {
    // Reads `redis://[user:password@]host[:port][/db]`, or `rediss://` for TLS. A `:`, `@`, `/`,
    // `?` or `#` in a name or password is written as `%3A`, `%40`, `%2F`, `%3F`, `%23`. Fails with
    // Usage on any other address; the message holds nothing of it.
    parse url:str -> Result<RedisOptions, RedisError> {
        wrong: RedisError = failure(RedisErrorKind.Usage, "the address is not redis://[user:password@]host[:port][/db] or rediss://");
        parsed: Result<Url, UrlError> = Url.parse(url);
        if (parsed.isErr()) { return Result.Err(wrong); }
        u: Url = parsed.unwrap();
        o: RedisOptions;
        if (u.scheme == "rediss") { o.tls = true; }
        else if (!(u.scheme == "redis")) { return Result.Err(wrong); }
        // a `?` or `#` here is most likely one in a password that was not encoded
        if (!url[u.scheme.len()..].startsWith("://") || url.contains("?") || url.contains("#")) { return Result.Err(wrong); }
        // `Url` drops the user and password, so they are taken here
        rest: str = url[u.scheme.len() + 3..];
        rest = rest[..rest.find("/").unwrapOr(rest.len)];
        if (rest.endsWith(":")) { return Result.Err(wrong); }
        match rest.findLast("@") {
            Some(at) {
                who: str = rest[..at];
                colon: long = who.find(":").unwrapOr(who.len);
                o.user = who[..colon].percentDecode();
                if (colon < who.len) { o.password = who[colon + 1..].percentDecode(); }
            }
            None { }
        }
        unsafe {
            if (!u.host.isEmpty()) { o.host = u.host.view().percentDecode(); }
            path: str = u.path.view();
            if (path.len > 1) {
                n: Option<long> = path[1..].parseLong();
                if (n.isNone() || n.unwrap() < 0) { return Result.Err(wrong); }
                o.db = path[1..].parseLong().unwrap();
            }
        }
        if (u.port > 0) { o.port = u.port; }
        return Result.Ok(o);
    }
}

// ─── the connection ─────────────────────────────────────────────────────────

// Whole milliseconds, rounded up
local msUp ns:long -> long {
    ms: long = ns / NS_PER_MS;
    if (ns % NS_PER_MS > 0) { ms += 1; }
    return ms;
}

// A connection to a server. Every call that sends fails with Server when the server answers with
// an error, with Usage when the command cannot be sent, and with Connection, Timeout, Protocol or
// TooLarge when the connection is lost, after which `isOpen` is false. The typed commands also
// fail with Unexpected when the reply is of another kind. Dropping it closes it.
pub struct Redis {
    pkg conn: Connection,
    pkg line: String,
    pkg timeout: long,              // `NO_LIMIT` for none
    pkg maxReply: long, pkg maxDepth: long,
    pkg fault: String,              // why the connection can't be used; "" while it can
    pkg proto: long,
    pkg pushed: Vec<RedisReply>, pkg pushedSize: long       // kept for takePushes, and about how many bytes they hold
}

// Where a SCAN is. Start with `RedisScan.of` and call `scan` or `scanKey` until `isDone`.
pub struct RedisScan { pkg pattern: String, pkg count: long, pkg cursor: String, pkg done: bool }
methods RedisScan {
    // A scan from the start for what matches `pattern`, a glob such as "user:*"
    of pattern:str -> RedisScan { return RedisScan { pattern: String.of(pattern), count: 100, cursor: String.of("0"), done: false }; }
    // How many the server is asked to look at in one call; 0 is 100
    withCount self n:long -> RedisScan { self.count = orElse(n, 100); return self; }
    // Whether the server has been through everything. A further call starts over.
    isDone &self -> bool { return self.done; }
}

// How `setWith` should behave beyond storing the value
pub struct RedisSet {
    expireAfter: long,              // let the key go after this long, rounded up to milliseconds; 0 or `NO_LIMIT` is never
    onlyNew: bool,                  // NX: only if the key is not there
    onlyOld: bool,                  // XX: only if it is
    keepTtl: bool                   // keep the expiry the key has
}
// `new` sets no condition and no expiry.
methods RedisSet for Default { new -> RedisSet { return RedisSet { expireAfter: 0, onlyNew: false, onlyOld: false, keepTtl: false }; } }

// How long a key still has. More answers may be added.
@open pub enum RedisTtl {
    Missing,                        // no such key
    Forever,                        // it does not expire
    Left(long)                      // nanoseconds until it does
}

methods Redis {
    // Connects, logs in and picks the database as `url` says; see `RedisOptions.parse` and `open`.
    connect url:str -> Result<Redis, RedisError> {
        opts: RedisOptions = RedisOptions.parse(url)?;
        return Redis.open(&opts);
    }

    // Connects as `o` says. Fails with Usage when a password would go without TLS to another
    // computer and `allowCleartext` is not set, or `protocol` is not 0, 2 or 3; Connection, Tls or
    // Timeout when the server cannot be reached; Login when it refuses the user or password;
    // Server when it refuses the database or the client name.
    open o:&RedisOptions -> Result<Redis, RedisError> {
        host: String = o.host.clone();
        if (host.isEmpty()) { host = String.of("127.0.0.1"); }
        secret: bool = !o.user.isEmpty() || !o.password.isEmpty();
        here: bool = false;
        unsafe { here = isLoopback(host.view()); }
        if (secret && !o.tls && !o.allowCleartext && !here) {
            return Result.Err(failure(RedisErrorKind.Usage, "the password would go unencrypted to another computer: use TLS, or set allowCleartext"));
        }
        if (o.protocol != 0 && o.protocol != 2 && o.protocol != 3) { return Result.Err(failure(RedisErrorKind.Usage, "the protocol is 2 or 3")); }
        connect: long = orElse(o.connectTimeout, 5 * NS_PER_SEC);
        timeout: long = orElse(o.timeout, 10 * NS_PER_SEC);
        u: Result<Connection, ConnectionError> = Result.Err(ConnectionError { kind: ConnectionErrorKind.Connect });
        unsafe { u = Connection.connect(host.view(), orElse(o.port, 6379), connect); }
        conn: Connection;
        match u {
            Ok(x) { conn = take(&x); }
            Err(why) { unsafe { return Result.Err(carried(&why, why.message.view())); } }
        }
        conn.setWriteTimeout(connect);
        if (o.tls) {
            how: ConnectionOptions;
            match o.roots { Some(r) { how.roots = Option.Some(r.clone()); } None { } }
            done: Result<void, ConnectionError> = Result.Ok();
            unsafe { done = conn.startTls(host.view(), &how); }
            match done {
                Ok(x) { }
                Err(why) { unsafe { return Result.Err(carried(&why, why.message.view())); } }
            }
        }
        conn.setReadTimeout(NO_LIMIT);              // replies have their own limit, from `arm`
        // the login and SELECT are part of connecting
        db: Redis = Redis { conn: take(&conn), timeout: connect, maxReply: orElse(o.maxReply, 600 << 20),
            maxDepth: orElse(o.maxDepth, 128), proto: 2 };
        db.greet(o)?;
        db.timeout = timeout;
        db.conn.setWriteTimeout(timeout);
        if (timeout < NO_LIMIT) { db.conn.setMinWriteRate(16384); }
        return Result.Ok(db);
    }

    // HELLO, or AUTH for a server too old for it, then the client name and the database
    local greet &self o:&RedisOptions -> Result<void, RedisError> {
        login: bool = !o.user.isEmpty() || !o.password.isEmpty();
        user: String = o.user.clone();
        if (user.isEmpty()) { user = String.of("default"); }
        old: bool = o.protocol == 2;
        if (!old) {
            args: Vec<String>;
            args.push(String.of("HELLO"));
            args.push(String.of("3"));
            if (login) { args.push(String.of("AUTH")); args.push(user.clone()); args.push(o.password.clone()); }
            if (!o.clientName.isEmpty()) { args.push(String.of("SETNAME")); args.push(o.clientName.clone()); }
            hello: RedisPipeline;
            hello.commandList(&args);
            v: RedisReply = self.exchange(&hello.out, 0)?;
            match v {
                Error(m) {
                    // a server that has never heard of HELLO, or of version 3
                    if (m.startsWith("NOPROTO") || m.startsWith("ERR unknown command")) { old = true; }
                    else { return Result.Err(self.refused(m, &o.password, false)); }
                }
                _ { self.proto = 3; }
            }
        }
        if (old && login) {
            a: RedisPipeline;
            if (o.user.isEmpty()) { a.command("AUTH", o.password); } else { a.command("AUTH", o.user, o.password); }
            v: RedisReply = self.exchange(&a.out, 0)?;
            match v { Error(m) { return Result.Err(self.refused(m, &o.password, true)); } _ { } }
        }
        if (old && !o.clientName.isEmpty()) {
            r: Result<void, RedisError> = self.ok(self.command("CLIENT", "SETNAME", o.clientName));
            match r {
                Ok(x) { }
                Err(e) {
                    if (e.kind != RedisErrorKind.Server) { return Result.Err(e); }
                    return Result.Err(self.refused(&e.message, &o.password, false));
                }
            }
        }
        if (o.db != 0) {
            r: Result<void, RedisError> = self.ok(self.command("SELECT", o.db));
            match r {
                Ok(x) { }
                Err(e) {
                    if (e.kind != RedisErrorKind.Server) { return Result.Err(e); }
                    return Result.Err(self.refused(&e.message, &o.password, false));
                }
            }
        }
        return Result.Ok();
    }

    // A server's error while connecting: Login when it is about who is asking. Old servers repeat
    // a command's arguments in their errors, so a message with the password in it is not passed on.
    local refused &self message:&String password:&String auth:bool -> RedisError {
        e: RedisError = failure(RedisErrorKind.Server, "");
        e.message = message.clone();
        code: String = e.code().unwrapOr(String.new());
        // "ERR AUTH <password> called without any password configured" has no code of its own
        if (auth || code == "NOAUTH" || code == "WRONGPASS" || message.startsWith("ERR AUTH")) { e.kind = RedisErrorKind.Login; }
        unsafe {
            if (!password.isEmpty() && message.contains(password.view())) { e.message = String.of("ERR the server refused the login"); }
        }
        return e;
    }

    // 2 or 3, the protocol in use
    protocol &self -> long { return self.proto; }
    // False once the connection can't be used any more
    isOpen &self -> bool { return self.fault.isEmpty(); }
    // Closes the connection; later calls fail with Connection
    close &self -> void {
        if (self.fault.isEmpty()) { self.fault = String.of("the connection was closed"); }
        self.conn.close();
    }
    // The push messages (RESP3) that came between replies since the last call, such as tracking
    // invalidations. The oldest are dropped past 1000, or past `maxReply` bytes.
    takePushes &self -> Vec<RedisReply> { self.pushedSize = 0; return take(&self.pushed); }

    // ─── reading ────────────────────────────────────────────────────────────

    // Gives the connection up: `why` is what every later call will say
    local broke &self kind:RedisErrorKind why:str -> RedisError {
        if (self.fault.isEmpty()) { self.fault = String.of(why); }
        self.conn.close();
        return failure(kind, why);
    }
    local wireError &self why:&ConnectionError -> RedisError {
        said: str = "the server closed the connection";
        match why.kind {
            Timeout { said = "no reply in time"; }
            TooLong { said = "a line in the reply is too long"; }
            Malformed { said = "a line in the reply does not end as it should"; }
            _ { }
        }
        e: RedisError = carried(why, said);
        _ = self.broke(e.kind, said);
        return e;
    }
    local garbled &self -> RedisError { return self.broke(RedisErrorKind.Protocol, "the reply is not what a Redis server sends"); }
    local tooLarge &self -> RedisError { return self.broke(RedisErrorKind.TooLarge, "the reply is larger than maxReply or nests past maxDepth"); }

    // Sets the time by which the next reply must be in: `extra` more than usual
    local arm &self extra:long -> void {
        self.conn.setReadDeadline(0);
        if (self.timeout < NO_LIMIT && extra < NO_LIMIT - self.timeout) { self.conn.setReadDeadline(self.timeout + extra.max(0)); }
    }

    // One value off the wire. `room` is what may still be used of `maxReply`. Nothing is set aside
    // for a count or a length the server claims: it grows as the bytes come.
    local parse &self depth:long inout room:long -> Result<RedisReply, RedisError> {
        first: Result<u8, ConnectionError> = self.conn.readByte();
        type: long = 0;
        match first { Ok(c) { type = c; } Err(why) { return Result.Err(self.wireError(&why)); } }
        got: Result<void, ConnectionError> = self.conn.readLine(&self.line, LINE_MAX);
        match got { Ok(x) { } Err(why) { return Result.Err(self.wireError(&why)); } }
        room -= COST + self.line.len();
        if (room < 0) { return Result.Err(self.tooLarge()); }

        match type {
            '+' { return Result.Ok(RedisReply.Simple(self.line.clone())); }
            '-' { return Result.Ok(RedisReply.Error(self.line.clone())); }
            _ { }
        }
        if (type == ':') {
            n: Option<long> = Option.None;
            unsafe { n = self.line.view().parseLong(); }
            if (n.isNone()) { return Result.Err(self.garbled()); }
            return Result.Ok(RedisReply.Int(n.unwrap()));
        }
        if (type == '_') {
            if (!self.line.isEmpty()) { return Result.Err(self.garbled()); }
            return Result.Ok(RedisReply.Nil);
        }
        if (type == '#') {
            if (self.line == "t") { return Result.Ok(RedisReply.Bool(true)); }
            if (self.line == "f") { return Result.Ok(RedisReply.Bool(false)); }
            return Result.Err(self.garbled());
        }
        if (type == ',') {
            d: Option<f64> = Option.None;
            unsafe { d = f64.parse(self.line.view()); }
            if (d.isNone()) { return Result.Err(self.garbled()); }
            return Result.Ok(RedisReply.Double(d.unwrap()));
        }
        if (type == '(') {
            digits: long = self.line.len();
            unsafe {
                t: str = self.line.view();
                for i in 0..digits {
                    c: long = t[i];
                    if (!c.isDigit() && !(i == 0 && digits > 1 && c == '-')) { return Result.Err(self.garbled()); }
                }
            }
            if (digits == 0) { return Result.Err(self.garbled()); }
            return Result.Ok(RedisReply.BigNumber(self.line.clone()));
        }

        // what is left starts with a length or a count
        claimed: Option<long> = Option.None;
        unsafe { claimed = self.line.view().parseLong(); }
        if (claimed.isNone()) { return Result.Err(self.garbled()); }
        n: long = claimed.unwrap();
        if (n == -1 && (type == '$' || type == '*')) { return Result.Ok(RedisReply.Nil); }
        if (n < 0) { return Result.Err(self.garbled()); }

        if (type == '$' || type == '!' || type == '=') {
            if (n > room) { return Result.Err(self.tooLarge()); }
            room -= n;
            s: String;
            got = self.conn.readText(n, &s);
            match got { Ok(x) { } Err(why) { return Result.Err(self.wireError(&why)); } }
            cr: long = 0;
            lf: long = 0;
            for i in 0..2 {
                c: Result<u8, ConnectionError> = self.conn.readByte();
                match c {
                    Ok(x) { if (i == 0) { cr = x; } else { lf = x; } }
                    Err(why) { return Result.Err(self.wireError(&why)); }
                }
            }
            if (cr != 13 || lf != 10) { return Result.Err(self.garbled()); }
            match type {
                '!' { return Result.Ok(RedisReply.Error(s)); }
                '$' { return Result.Ok(RedisReply.Text(s)); }
                _ { }
            }
            kind: String;
            text: String;
            unsafe {
                t: str = s.view();
                if (t.len < 4 || t[3] != ':') { return Result.Err(self.garbled()); }
                kind.pushStr(t[..3]);
                text.pushStr(t[4..]);
            }
            return Result.Ok(RedisReply.Verbatim(kind, text));
        }

        if (type != '*' && type != '%' && type != '~' && type != '>' && type != '|') { return Result.Err(self.garbled()); }
        if (depth >= self.maxDepth || n > room / COST) { return Result.Err(self.tooLarge()); }
        if (type == '%' || type == '|') { n *= 2; }
        items: Vec<RedisReply>;
        for _ in 0..n {
            v: Result<RedisReply, RedisError> = self.parse(depth + 1, &room);
            items.push(v?);
        }
        match type {
            '*' { return Result.Ok(RedisReply.Array(items)); }
            '%' { return Result.Ok(RedisReply.Map(items)); }
            '~' { return Result.Ok(RedisReply.Set(items)); }
            '>' { return Result.Ok(RedisReply.Push(items)); }
            _ { }
        }
        // attributes come before the value they describe
        x: RedisReply = self.parse(depth + 1, &room)?;
        items.insert(0, x);
        return Result.Ok(RedisReply.Attributed(items));
    }

    // The next reply that answers a command. Pushes on the way are set aside.
    local reply &self extra:long -> Result<RedisReply, RedisError> {
        self.arm(extra);
        room: long = self.maxReply;         // for the reply and the pushes ahead of it
        loop {
            before: long = room;
            x: RedisReply = self.parse(0, &room)?;
            if (!isPush(&x)) { return Result.Ok(x); }
            size: long = before - room;
            if (size > self.maxReply - self.pushedSize) { self.pushed.clear(); self.pushedSize = 0; }
            self.pushedSize += size;
            if (self.pushed.len() >= PUSHES_KEPT) { _ = self.pushed.removeAt(0); }
            self.pushed.push(x);
        }
        return Result.Err(self.garbled());
    }

    local unusable &self -> RedisError {
        e: RedisError = failure(RedisErrorKind.Connection, "");
        e.message = String.format("the connection is unusable: {}", self.fault);
        return e;
    }
    // Whether the connection can take a new request: it works, and the server has not said
    // anything that nobody asked for
    local ready &self -> Result<void, RedisError> {
        if (!self.fault.isEmpty()) { return Result.Err(self.unusable()); }
        if (self.conn.buffered() > 0) {
            first: u8 = self.conn.peekByte().unwrap();
            if (first != '>' && first != '|') { return Result.Err(self.broke(RedisErrorKind.Protocol, "the server sent more replies than were asked for")); }
        }
        return Result.Ok();
    }
    local write &self bytes:str -> Result<void, RedisError> {
        done: Result<void, ConnectionError> = self.conn.writeAll(bytes);
        match done {
            Ok(x) { }
            Err(why) {
                e: RedisError = self.wireError(&why);
                e.message = String.of("the request could not be sent");
                return Result.Err(e);
            }
        }
        return Result.Ok();
    }
    // One encoded command and its reply, an error reply included
    local exchange &self request:&String extra:long -> Result<RedisReply, RedisError> {
        if (!self.fault.isEmpty() || self.conn.buffered() > 0) { self.ready()?; }      // the call costs when all is well
        unsafe { self.write(request.view())?; }
        return self.reply(extra);
    }
    // One command and its reply, with an error reply turned into an Err. `why` says why it
    // cannot be sent, or is "".
    local single &self request:&String why:str extra:long -> Result<RedisReply, RedisError> {
        if (why.len > 0) { return Result.Err(failure(RedisErrorKind.Usage, why)); }
        x: RedisReply = self.exchange(request, extra)?;
        if (x.isError()) { said: String = x.asString().unwrapOr(String.new()); unsafe { return Result.Err(failure(RedisErrorKind.Server, said.view())); } }
        return Result.Ok(x);
    }
    // `head` and then `tail` as one command
    local run &self extra:long head:[any] tail:[any] -> Result<RedisReply, RedisError> {
        request: String;
        why: str = encode(&request, head, tail);
        return self.single(&request, why, extra);
    }

    // Any command: its name and then its arguments. An error reply comes back as an Err. MULTI,
    // EXEC, DISCARD, SUBSCRIBE, MONITOR, HELLO, RESET and CLIENT REPLY are refused with Usage.
    command &self parts:...any -> Result<RedisReply, RedisError> { return self.run(0, parts, parts[..0]); }
    // The same for a command the server may sit on, such as BLPOP or a long script: the reply may
    // take `timeout` longer than usual. `NO_LIMIT` waits for ever; 0 adds nothing.
    commandWithin &self timeout:long parts:...any -> Result<RedisReply, RedisError> { return self.run(timeout, parts, parts[..0]); }
    // The same as `command`, the name and arguments in a list
    commandList &self args:&Vec<String> -> Result<RedisReply, RedisError> {
        p: RedisPipeline;
        p.commandList(args);
        return self.single(&p.out, p.bad, 0);
    }

    // ─── pipelines and transactions ─────────────────────────────────────────

    // Sends the commands and reads one reply for each, in order. A command the server refused has
    // an `Error` in its place. Fails with Usage, nothing sent, if a command cannot be sent, and
    // with the connection's error if it is lost, when some of them may have run.
    send &self p:&RedisPipeline -> Result<Vec<RedisReply>, RedisError> {
        if (p.bad.len > 0) { return Result.Err(failure(RedisErrorKind.Usage, p.bad)); }
        out: Vec<RedisReply>;
        self.ready()?;
        n: long = p.ends.len();
        first: long = 0;
        from: long = 0;
        while (first < n) {
            // as many commands as fit in a batch, and one that does not fit goes alone
            last: long = first + 1;
            while (last < n && p.ends.get(last) - from <= BATCH) { last += 1; }
            to: long = p.ends.get(last - 1);
            unsafe { self.write(p.out.view()[from..to])?; }
            for _ in first..last {
                out.push(self.reply(0)?);
            }
            first = last;
            from = to;
        }
        return Result.Ok(out);
    }

    // Runs the commands as one transaction, between MULTI and EXEC, which the pipeline must not
    // hold itself. None when a key given to `watch` changed, and nothing was done. A command the
    // server would not queue fails the whole of it with Server, nothing done. The replies may
    // themselves hold `Error`s, which Redis does not roll back.
    exec &self p:&RedisPipeline -> Result<Option<Vec<RedisReply>>, RedisError> {
        // a MULTI or EXEC inside would end the transaction early, and what came of it would be misread
        if (p.bad.len > 0) { return Result.Err(failure(RedisErrorKind.Usage, p.bad)); }
        // MULTI on its own first: behind a refused one the commands would run one by one
        t: RedisPipeline;
        t.command("MULTI");
        began: RedisReply = self.exchange(&t.out, 0)?;
        if (began.isError()) { said: String = began.asString().unwrapOr(String.new()); unsafe { return Result.Err(failure(RedisErrorKind.Server, said.view())); } }
        good: bool = false;
        match bare(began) { Simple(s) { good = s == "OK"; } _ { } }
        // whether a transaction is open is anybody's guess then
        if (!good) { return Result.Err(self.broke(RedisErrorKind.Unexpected, "the answer to MULTI is not OK")); }
        t.clear();
        t.out.pushString(p.out);
        for e in p.ends { t.ends.push(e); }
        t.command("EXEC");
        t.bad = "";                         // EXEC belongs here
        replies: Vec<RedisReply> = self.send(&t)?;
        why: String;
        for i in 0..replies.len() - 1 {
            if (replies.at(i).isError() && why.isEmpty()) { why = replies.at(i).asString().unwrapOr(String.new()); }
        }
        end: RedisReply = bare(replies.pop());
        match end {
            Array(items) {
                if (items.len() != p.ends.len()) { return Result.Err(self.garbled()); }
                return Result.Ok(Option.Some(items));
            }
            Nil { return Result.Ok(Option.None); }
            Error(m) {
                if (why.isEmpty()) { why = m.clone(); }
                else { why.pushStr(" (the transaction was discarded)"); }
                unsafe { return Result.Err(failure(RedisErrorKind.Server, why.view())); }
            }
            _ { return Result.Err(self.garbled()); }
        }
    }
    // Makes the next `exec` do nothing if one of `keys` changes before it
    watch &self keys:...any -> Result<void, RedisError> { return self.ok(self.prefixed(keys, "WATCH")); }
    // Forgets every watched key
    unwatch &self -> Result<void, RedisError> { return self.ok(self.command("UNWATCH")); }
    // `head` and then `rest`
    local prefixed &self rest:[any] head:...any -> Result<RedisReply, RedisError> { return self.run(0, head, rest); }

    // ─── what a reply should be ─────────────────────────────────────────────

    local unexpected &self -> RedisError { return failure(RedisErrorKind.Unexpected, "the server's reply is not of the kind expected"); }

    local ok &self sink r:Result<RedisReply, RedisError> -> Result<void, RedisError> {
        v: RedisReply = r?;
        match bare(v) {
            Simple(s) { if (s == "OK" || s == "PONG") { return Result.Ok(); } }
            _ { }
        }
        return Result.Err(self.unexpected());
    }
    local number &self sink r:Result<RedisReply, RedisError> -> Result<long, RedisError> {
        v: RedisReply = r?;
        match bare(v) { Int(n) { return Result.Ok(n); } _ { } }
        return Result.Err(self.unexpected());
    }
    local truth &self sink r:Result<RedisReply, RedisError> -> Result<bool, RedisError> {
        v: RedisReply = r?;
        b: Option<bool> = v.asBool();
        if (b.isSome()) { return Result.Ok(b.unwrap()); }
        return Result.Err(self.unexpected());
    }
    local maybeText &self sink r:Result<RedisReply, RedisError> -> Result<Option<String>, RedisError> {
        v: RedisReply = r?;
        match bare(v) {
            Nil { return Result.Ok(Option.None); }
            Text(s) { return Result.Ok(Option.Some(s)); }
            Verbatim(_, s) { return Result.Ok(Option.Some(s.clone())); }
            _ { }
        }
        return Result.Err(self.unexpected());
    }
    local maybeDouble &self sink r:Result<RedisReply, RedisError> -> Result<Option<f64>, RedisError> {
        v: RedisReply = r?;
        if (v.isNil()) { return Result.Ok(Option.None); }
        d: Option<f64> = v.asF64();
        if (d.isSome()) { return Result.Ok(d); }
        return Result.Err(self.unexpected());
    }
    // The elements of an array, set or map; a missing one (a RESP2 nil array) has none
    local items &self sink r:Result<RedisReply, RedisError> -> Result<Vec<RedisReply>, RedisError> {
        v: RedisReply = r?;
        match bare(v) {
            Array(x) { return Result.Ok(x); }
            Set(x) { return Result.Ok(x); }
            Map(x) { return Result.Ok(x); }
            Nil { none: Vec<RedisReply>; return Result.Ok(none); }
            _ { }
        }
        return Result.Err(self.unexpected());
    }
    // The same, all of them strings
    local texts &self sink r:Result<RedisReply, RedisError> -> Result<Vec<String>, RedisError> {
        out: Vec<String>;
        items: Vec<RedisReply> = self.items(r)?;
        for r in items {
            s: Option<String> = r.asString();
            if (s.isNone()) { return Result.Err(self.unexpected()); }
            out.push(s.unwrap());
        }
        return Result.Ok(out);
    }
    // ─── strings and keys ───────────────────────────────────────────────────

    // PING: whether the server answers
    ping &self -> Result<void, RedisError> { return self.ok(self.command("PING")); }
    // GET: the value of `key`, None when there is no such key
    get<K> &self read key:K -> Result<Option<String>, RedisError> { return self.maybeText(self.command("GET", key)); }
    // SET: stores `value` under `key`, dropping any expiry it had
    set<K, V> &self read key:K read value:V -> Result<void, RedisError> { return self.ok(self.command("SET", key, value)); }
    // SET as `how` says. False when `onlyNew` or `onlyOld` stopped it.
    setWith<K, V> &self read key:K read value:V how:&RedisSet -> Result<bool, RedisError> {
        args: Vec<String>;
        args.push(String.of("SET"));
        args.push(String.format("{}", key));
        args.push(String.format("{}", value));
        if (how.expireAfter > 0 && how.expireAfter < NO_LIMIT) { args.push(String.of("PX")); args.push(String.format("{}", msUp(how.expireAfter))); }
        if (how.onlyNew) { args.push(String.of("NX")); }
        if (how.onlyOld) { args.push(String.of("XX")); }
        if (how.keepTtl) { args.push(String.of("KEEPTTL")); }
        v: RedisReply = self.commandList(&args)?;
        if (v.isNil()) { return Result.Ok(false); }
        r: Result<RedisReply, RedisError> = Result.Ok(v);
        done: Result<void, RedisError> = self.ok(r);
        done?;
        return Result.Ok(true);
    }
    // MGET: the value of each key, None for a key that is not there
    mget &self keys:...any -> Result<Vec<Option<String>>, RedisError> {
        out: Vec<Option<String>>;
        items: Vec<RedisReply> = self.items(self.prefixed(keys, "MGET"))?;
        if (items.len() != keys.len) { return Result.Err(self.unexpected()); }
        for r in items {
            s: Option<String> = r.asString();
            if (s.isNone() && !r.isNil()) { return Result.Err(self.unexpected()); }
            out.push(s);
        }
        return Result.Ok(out);
    }
    // DEL: removes the keys and says how many were there
    del &self keys:...any -> Result<long, RedisError> { return self.number(self.prefixed(keys, "DEL")); }
    // EXISTS: how many of the keys are there, counting one named twice twice
    exists &self keys:...any -> Result<long, RedisError> { return self.number(self.prefixed(keys, "EXISTS")); }
    // PEXPIRE: lets the key go after `timeout`, rounded up to milliseconds. 0 or less removes it
    // at once. False when there is no such key.
    expire<K> &self read key:K timeout:long -> Result<bool, RedisError> { return self.truth(self.command("PEXPIRE", key, msUp(timeout))); }
    // PERSIST: takes the expiry off. False when there was none, or no such key.
    persist<K> &self read key:K -> Result<bool, RedisError> { return self.truth(self.command("PERSIST", key)); }
    // PTTL: how long the key has left
    ttl<K> &self read key:K -> Result<RedisTtl, RedisError> {
        ms: long = self.number(self.command("PTTL", key))?;
        if (ms == -2) { return Result.Ok(RedisTtl.Missing); }
        if (ms == -1) { return Result.Ok(RedisTtl.Forever); }
        if (ms < 0) { return Result.Err(self.unexpected()); }
        return Result.Ok(RedisTtl.Left(ms.min(NO_LIMIT / NS_PER_MS) * NS_PER_MS));
    }
    // INCR: adds 1 and gives the new value
    incr<K> &self read key:K -> Result<long, RedisError> { return self.number(self.command("INCR", key)); }
    // DECR: takes 1 away and gives the new value
    decr<K> &self read key:K -> Result<long, RedisError> { return self.number(self.command("DECR", key)); }
    // INCRBY: adds `by` and gives the new value
    incrBy<K> &self read key:K by:long -> Result<long, RedisError> { return self.number(self.command("INCRBY", key, by)); }

    // ─── hashes ─────────────────────────────────────────────────────────────

    // HSET: 1 when the field is new, 0 when it was overwritten
    hset<K, F, V> &self read key:K read field:F read value:V -> Result<long, RedisError> { return self.number(self.command("HSET", key, field, value)); }
    // HGET: the field's value, None when there is no such key or field
    hget<K, F> &self read key:K read field:F -> Result<Option<String>, RedisError> { return self.maybeText(self.command("HGET", key, field)); }
    // HDEL: how many of the fields were there
    hdel<K> &self read key:K fields:...any -> Result<long, RedisError> { return self.number(self.prefixed(fields, "HDEL", key)); }
    // HEXISTS: whether the field is there
    hexists<K, F> &self read key:K read field:F -> Result<bool, RedisError> { return self.truth(self.command("HEXISTS", key, field)); }
    // HLEN: how many fields, 0 for no such key
    hlen<K> &self read key:K -> Result<long, RedisError> { return self.number(self.command("HLEN", key)); }
    // HINCRBY: adds `by` to the field and gives the new value
    hincrBy<K, F> &self read key:K read field:F by:long -> Result<long, RedisError> { return self.number(self.command("HINCRBY", key, field, by)); }
    // HGETALL: every field and its value, empty for no such key
    hgetAll<K> &self read key:K -> Result<HashMap<String, String>, RedisError> {
        flat: Vec<String> = self.texts(self.command("HGETALL", key))?;
        if (flat.len() % 2 != 0) { return Result.Err(self.unexpected()); }
        out: HashMap<String, String>;
        for i in 0..flat.len() / 2 { out.put(flat.at(2 * i).clone(), flat.at(2 * i + 1).clone()); }
        return Result.Ok(out);
    }

    // ─── lists ──────────────────────────────────────────────────────────────

    // LPUSH: puts the values at the front, one after another, and gives the list's new length
    lpush<K> &self read key:K values:...any -> Result<long, RedisError> { return self.number(self.prefixed(values, "LPUSH", key)); }
    // RPUSH: puts the values at the end and gives the list's new length
    rpush<K> &self read key:K values:...any -> Result<long, RedisError> { return self.number(self.prefixed(values, "RPUSH", key)); }
    // LPOP: takes the first element, None when the list is empty
    lpop<K> &self read key:K -> Result<Option<String>, RedisError> { return self.maybeText(self.command("LPOP", key)); }
    // RPOP: takes the last element, None when the list is empty
    rpop<K> &self read key:K -> Result<Option<String>, RedisError> { return self.maybeText(self.command("RPOP", key)); }
    // LLEN: the list's length, 0 for no such key
    llen<K> &self read key:K -> Result<long, RedisError> { return self.number(self.command("LLEN", key)); }
    // LRANGE: the elements from `start` to `stop`, both included; -1 is the last
    lrange<K> &self read key:K start:long stop:long -> Result<Vec<String>, RedisError> { return self.texts(self.command("LRANGE", key, start, stop)); }
    // BLPOP: takes the first element, waiting up to `timeout` for one. `NO_LIMIT` waits for ever;
    // 0 is the connection's `timeout`. None when none came. A part of a second needs Redis 6.
    blpop<K> &self read key:K timeout:long -> Result<Option<String>, RedisError> {
        wait: long = orElse(timeout, self.timeout);
        ms: long = 0;                       // to BLPOP, 0 is for ever
        if (wait < NO_LIMIT) { ms = msUp(wait); }
        seconds: String;
        seconds.pushLong(ms / 1000);
        part: long = ms % 1000;
        if (part > 0) {
            seconds.push('.');
            seconds.push(('0' + part / 100) as char);
            seconds.push(('0' + part / 10 % 10) as char);
            seconds.push(('0' + part % 10) as char);
        }
        v: RedisReply = self.commandWithin(wait, "BLPOP", key, seconds)?;
        if (v.isNil()) { return Result.Ok(Option.None); }
        items: Vec<RedisReply> = v.intoItems();
        if (items.len() != 2) { return Result.Err(self.unexpected()); }
        return Result.Ok(items.at(1).asString());
    }

    // ─── sets ───────────────────────────────────────────────────────────────

    // SADD: how many of the members were new
    sadd<K> &self read key:K members:...any -> Result<long, RedisError> { return self.number(self.prefixed(members, "SADD", key)); }
    // SREM: how many of the members were there
    srem<K> &self read key:K members:...any -> Result<long, RedisError> { return self.number(self.prefixed(members, "SREM", key)); }
    // SMEMBERS: every member, in no order
    smembers<K> &self read key:K -> Result<Vec<String>, RedisError> { return self.texts(self.command("SMEMBERS", key)); }
    // SISMEMBER: whether `member` is in the set
    sismember<K, V> &self read key:K read member:V -> Result<bool, RedisError> { return self.truth(self.command("SISMEMBER", key, member)); }
    // SCARD: how many members
    scard<K> &self read key:K -> Result<long, RedisError> { return self.number(self.command("SCARD", key)); }

    // ─── sorted sets ────────────────────────────────────────────────────────

    // ZADD: 1 when the member is new, 0 when only its score was set
    zadd<K, V> &self read key:K score:f64 read member:V -> Result<long, RedisError> { return self.number(self.command("ZADD", key, score, member)); }
    // ZREM: how many of the members were there
    zrem<K> &self read key:K members:...any -> Result<long, RedisError> { return self.number(self.prefixed(members, "ZREM", key)); }
    // ZSCORE: the member's score, None when it is not there
    zscore<K, V> &self read key:K read member:V -> Result<Option<f64>, RedisError> { return self.maybeDouble(self.command("ZSCORE", key, member)); }
    // ZINCRBY: adds `by` to the member's score and gives the new one
    zincrBy<K, V> &self read key:K by:f64 read member:V -> Result<f64, RedisError> {
        d: Option<f64> = self.maybeDouble(self.command("ZINCRBY", key, by, member))?;
        if (d.isSome()) { return Result.Ok(d.unwrap()); }
        return Result.Err(self.unexpected());
    }
    // ZRANK: where the member stands, from 0 for the lowest score; None when it is not there
    zrank<K, V> &self read key:K read member:V -> Result<Option<long>, RedisError> {
        v: RedisReply = self.command("ZRANK", key, member)?;
        if (v.isNil()) { return Result.Ok(Option.None); }
        n: Option<long> = v.asLong();
        if (n.isNone()) { return Result.Err(self.unexpected()); }
        return Result.Ok(n);
    }
    // ZCARD: how many members
    zcard<K> &self read key:K -> Result<long, RedisError> { return self.number(self.command("ZCARD", key)); }
    // ZRANGE: the members from position `start` to `stop`, lowest score first; -1 is the last
    zrange<K> &self read key:K start:long stop:long -> Result<Vec<String>, RedisError> { return self.texts(self.command("ZRANGE", key, start, stop)); }
    // The same with each member's score
    zrangeWithScores<K> &self read key:K start:long stop:long -> Result<Vec<(String, f64)>, RedisError> {
        // RESP3 sends a list of pairs, RESP2 members and scores in turn
        items: Vec<RedisReply> = self.items(self.command("ZRANGE", key, start, stop, "WITHSCORES"))?;
        n: long = items.len();
        if (self.proto < 3 && n % 2 != 0) { return Result.Err(self.unexpected()); }
        if (self.proto < 3) { n /= 2; }
        out: Vec<(String, f64)>;
        for i in 0..n {
            e: Option<(String, f64)> = Option.None;
            if (self.proto < 3) { e = scored(items.at(2 * i), items.at(2 * i + 1)); }
            else {
                match items.at(i) {
                    Array(pair) { if (pair.len() == 2) { e = scored(pair.at(0), pair.at(1)); } }
                    _ { }
                }
            }
            if (e.isNone()) { return Result.Err(self.unexpected()); }
            out.push(e.unwrap());
        }
        return Result.Ok(out);
    }

    // ─── scanning and publishing ────────────────────────────────────────────

    // SCAN: the next few keys that match. An empty list is not the end; `s.isDone` is. A key may
    // be given more than once.
    scan &self inout s:RedisScan -> Result<Vec<String>, RedisError> {
        r: Result<RedisReply, RedisError> = self.command("SCAN", s.cursor, "MATCH", s.pattern, "COUNT", s.count);
        return self.page(r, &s);
    }
    // The same inside one key: `command` is "HSCAN" (fields and values in turn), "SSCAN" or
    // "ZSCAN" (members and scores in turn)
    scanKey<K> &self command:str read key:K inout s:RedisScan -> Result<Vec<String>, RedisError> {
        r: Result<RedisReply, RedisError> = self.command(command, key, s.cursor, "MATCH", s.pattern, "COUNT", s.count);
        return self.page(r, &s);
    }
    local page &self sink r:Result<RedisReply, RedisError> inout s:RedisScan -> Result<Vec<String>, RedisError> {
        v: RedisReply = r?;
        items: Vec<RedisReply> = v.intoItems();
        if (items.len() != 2) { return Result.Err(self.unexpected()); }
        found: RedisReply = items.pop();
        next: Option<String> = items.at(0).asString();
        if (next.isNone()) { return Result.Err(self.unexpected()); }
        s.cursor = next.unwrap();
        s.done = s.cursor == "0";
        out: Result<RedisReply, RedisError> = Result.Ok(found);
        return self.texts(out);
    }

    // PUBLISH: sends `message` on `channel` and says how many got it
    publish<C, V> &self read channel:C read message:V -> Result<long, RedisError> { return self.number(self.command("PUBLISH", channel, message)); }
}

// ─── subscribing ────────────────────────────────────────────────────────────

// What a subscriber receives
pub struct RedisMessage {
    pattern: Option<String>,        // the pattern that matched; None for a subscribed channel
    channel: String,
    payload: Option<String>         // None when it is not a string, as with tracking invalidations
}

// A connection that only listens
pub struct RedisSubscriber {
    pkg db: Redis,
    pkg channels: Vec<String>,
    pkg patterns: Vec<String>,
    pkg queued: Vec<RedisMessage>,  // arrived while a subscription was being confirmed
    pkg queuedSize: long            // about how many bytes they hold
}

// The message in `v`, if it is one
local messageIn sink v:RedisReply -> Option<RedisMessage> {
    items: Vec<RedisReply> = v.intoItems();
    if (items.len() < 3) { return Option.None; }
    kind: String = items.at(0).asString().unwrapOr(String.new());
    at: long = 1;
    pattern: Option<String>;
    if (kind == "pmessage" && items.len() == 4) { pattern = items.at(1).asString(); at = 2; }
    else if (!(kind == "message" && items.len() == 3)) { return Option.None; }
    return Option.Some(RedisMessage { pattern: pattern, channel: items.at(at).asString().unwrapOr(String.new()),
        payload: items.at(at + 1).asString() });
}

// About how many bytes a message holds
local weight m:&Option<RedisMessage> -> long {
    n: long = 4 * COST;
    match m {
        Some(x) {
            n += x.channel.len();
            match x.payload { Some(s) { n += s.len(); } None { } }
        }
        None { }
    }
    return n;
}

local without inout names:Vec<String> name:&String -> void {
    for (i: long = 0; i < names.len();) {
        if (names.at(i) == name) { _ = names.removeAt(i); }
        else { i += 1; }
    }
}

methods RedisSubscriber {
    // As `Redis.connect`
    connect url:str -> Result<RedisSubscriber, RedisError> {
        db: Redis = Redis.connect(url)?;
        return Result.Ok(RedisSubscriber { db: db, queuedSize: 0 });
    }
    // As `Redis.open`
    open o:&RedisOptions -> Result<RedisSubscriber, RedisError> {
        db: Redis = Redis.open(o)?;
        return Result.Ok(RedisSubscriber { db: db, queuedSize: 0 });
    }

    // Listens to the channels and returns once the server has confirmed them. Fails with Usage
    // when none is named, Server when it refuses, or as the connection fails. Messages that come in
    // meanwhile wait for `receive`; more than `maxReply` bytes of them are TooLarge.
    subscribe &self channels:...any -> Result<void, RedisError> { return self.change("SUBSCRIBE", channels); }
    // The same for every channel that matches one of the glob patterns
    psubscribe &self patterns:...any -> Result<void, RedisError> { return self.change("PSUBSCRIBE", patterns); }
    // Stops listening to the channels; with no names, to all of them. Fails as `subscribe` does.
    unsubscribe &self channels:...any -> Result<void, RedisError> { return self.change("UNSUBSCRIBE", channels); }
    // The same for patterns
    punsubscribe &self patterns:...any -> Result<void, RedisError> { return self.change("PUNSUBSCRIBE", patterns); }
    // Closes the connection
    close &self -> void { self.db.close(); }
    // False once the connection can't be used any more
    isOpen &self -> bool { return self.db.isOpen(); }

    // Sends a (un)subscribe and reads until the server has confirmed every name
    local change &self verb:str names:[any] -> Result<void, RedisError> {
        pattern: bool = verb[0] == 'P';
        dropping: bool = verb.contains("UNSUB");
        list: Vec<String>;
        list.push(String.of(verb));
        for i in 0..names.len {
            s: String;
            writeArgs(s, "{}", names[i..i + 1]);
            list.push(s);
        }
        expect: long = names.len;
        if (expect == 0) {
            if (!dropping) { return Result.Err(failure(RedisErrorKind.Usage, "no channel to subscribe to")); }
            if (pattern) { expect = self.patterns.len().max(1); } else { expect = self.channels.len().max(1); }
        }
        request: RedisPipeline;
        request.commandList(&list);
        // no `ready` here: messages may well be waiting to be read
        if (!self.db.fault.isEmpty()) { return Result.Err(self.db.unusable()); }
        unsafe { self.db.write(request.out.view())?; }
        done: long = 0;
        self.db.arm(0);
        room: long = self.db.maxReply;      // for all the confirmations and what comes between
        while (done < expect) {
            x: RedisReply = self.db.parse(0, &room)?;
            if (x.isError()) { said: String = x.asString().unwrapOr(String.new()); unsafe { return Result.Err(failure(RedisErrorKind.Server, said.view())); } }
            items: Vec<RedisReply> = x.intoItems();
            kind: String;
            if (items.len() > 0) { kind = items.at(0).asString().unwrapOr(String.new()); }
            if (kind == "message" || kind == "pmessage") {
                m: Option<RedisMessage> = messageIn(RedisReply.Array(items));
                if (m.isNone()) { return Result.Err(self.db.garbled()); }
                // reading them is up to the caller, so only so many can wait
                self.queuedSize += weight(&m);
                if (self.queuedSize > self.db.maxReply) { return Result.Err(self.db.tooLarge()); }
                self.queued.push(m.unwrap());
                continue;
            }
            low: String = String.of(verb);
            low.makeLower();
            if (items.len() != 3 || !(kind == low)) { return Result.Err(self.db.garbled()); }
            done += 1;
            name: Option<String> = items.at(1).asString();
            if (name.isSome()) {
                n: String = name.unwrap();
                if (pattern) { without(&self.patterns, &n); if (!dropping) { self.patterns.push(n); } }
                else { without(&self.channels, &n); if (!dropping) { self.channels.push(n); } }
            }
        }
        return Result.Ok();
    }

    // The next message, waiting up to `timeout` for one to start (`NO_LIMIT`: for ever; 0: the
    // connection's `timeout`). None when none came, which leaves the connection as it was. Fails
    // with Server on an error from the server, or as the connection fails.
    receive &self timeout:long -> Result<Option<RedisMessage>, RedisError> {
        if (self.queued.len() > 0) {
            m: Option<RedisMessage> = Option.Some(self.queued.removeAt(0));
            self.queuedSize -= weight(&m);
            return Result.Ok(m);
        }
        if (!self.db.fault.isEmpty()) { return Result.Err(self.db.unusable()); }
        wait: long = orElse(timeout, self.db.timeout);
        until: long = 0;
        if (wait < NO_LIMIT) { until = Instant.monotonic().asNanos() + wait.max(NS_PER_MS); }
        loop {
            if (self.db.conn.buffered() == 0) {
                self.db.conn.setReadDeadline(0);
                limit: long = NO_LIMIT;
                if (until != 0) { limit = (until - Instant.monotonic().asNanos()).max(1); }
                any: Result<bool, ConnectionError> = self.db.conn.waitReadable(limit);
                match any {
                    Ok(some) { if (!some) { return Result.Ok(Option.None); } }
                    Err(why) { return Result.Err(self.db.wireError(&why)); }
                }
            }
            self.db.arm(0);
            room: long = self.db.maxReply;
            x: RedisReply = self.db.parse(0, &room)?;
            if (x.isError()) { said: String = x.asString().unwrapOr(String.new()); unsafe { return Result.Err(failure(RedisErrorKind.Server, said.view())); } }
            m: Option<RedisMessage> = messageIn(x);
            if (m.isSome()) { return Result.Ok(m); }
            // anything else, such as the answer to a ping, is passed over
            if (until != 0 && Instant.monotonic().asNanos() >= until) { return Result.Ok(Option.None); }
        }
        return Result.Ok(Option.None);
    }
}
