// redis.k against a small fake server in the test: the protocol, pipelines, transactions, publish and
// subscribe, and the replies a client has to refuse.
#include <stdlib::{core, mem, string, vec, option, result, fmt, io, net, thread, map, time}>
#include <redis::redis>

// The arguments of the first command in `buf`, and how many bytes it took; 0 until it is whole
local commandIn buf:&String inout args:Vec<String> -> long {
    args.clear();
    unsafe {
        b: str = buf.view();
        at: long = b.find("\r\n").unwrapOr(-1);
        if (at < 0) { return 0; }
        n: long = b[1..at].parseLong().unwrapOr(0);
        at += 2;
        for i in 0..n {
            end: long = b.findFrom("\r\n", at).unwrapOr(-1);
            if (end < 0) { return 0; }
            size: long = b[at + 1..end].parseLong().unwrapOr(0);
            at = end + 2;
            if (at + size + 2 > b.len) { return 0; }
            args.push(String.of(b[at..at + size]));
            at += size + 2;
        }
        return at;
    }
}

local bulk s:&String -> String { return String.format("${}\r\n{}\r\n", s.len(), s); }

// The reply to a typed command: enough of each to be read
local canned name:&String key:&String all:&String old:bool -> String {
    one: str = "$1\r\nv\r\n";
    two: str = "*2\r\n$1\r\na\r\n$1\r\nb\r\n";
    if (key == "wrong") { return String.of("+WRONG\r\n"); }
    if (name == "MGET") { return String.of("*2\r\n$1\r\nv\r\n_\r\n"); }
    if (name == "EXISTS" || name == "PEXPIRE" || name == "HSET" || name == "HDEL" || name == "HEXISTS" || name == "SREM" || name == "ZADD" || name == "ZREM") { return String.of(":1\r\n"); }
    if (name == "PERSIST" || name == "SISMEMBER" || name == "ZRANK") { return String.of(":0\r\n"); }
    if (name == "HLEN" || name == "LPUSH" || name == "LLEN" || name == "SADD" || name == "SCARD" || name == "ZCARD") { return String.of(":2\r\n"); }
    if (name == "INCR") { return String.of(":5\r\n"); }
    if (name == "DECR" || name == "RPUSH" || name == "PUBLISH") { return String.of(":3\r\n"); }
    if (name == "HINCRBY") { return String.of(":4\r\n"); }
    if (name == "INCRBY") { return String.of(":10\r\n"); }
    if (name == "HGET" || name == "LPOP") { return String.of(one); }
    if (name == "RPOP") { return String.of("_\r\n"); }
    if (name == "HGETALL") { return String.of("%1\r\n$1\r\nf\r\n$1\r\nv\r\n"); }
    if (name == "LRANGE") { return String.of(two); }
    if (name == "SMEMBERS") { return String.of("~2\r\n$1\r\na\r\n$1\r\nb\r\n"); }
    if (name == "ZSCORE") { return String.of(",1.5\r\n"); }
    if (name == "ZINCRBY") { return String.of(",inf\r\n"); }
    if (name == "ZRANGE") {
        if (!all.contains("WITHSCORES")) { return String.of(two); }
        if (old) { return String.of("*4\r\n$1\r\na\r\n$1\r\n1\r\n$1\r\nb\r\n$3\r\n2.5\r\n"); }
        return String.of("*2\r\n*2\r\n$1\r\na\r\n,1\r\n*2\r\n$1\r\nb\r\n,2.5\r\n");
    }
    if (name == "UNWATCH") { return String.of("+OK\r\n"); }
    if (name == "PTTL") {
        if (key == "gone") { return String.of(":-2\r\n"); }
        if (key == "kept") { return String.of(":-1\r\n"); }
        if (key == "odd") { return String.of(":-5\r\n"); }
        if (key == "huge") { return String.of(":9223372036854775807\r\n"); }
        return String.of(":1500\r\n");
    }
    if (name == "BLPOP") {
        if (key == "slow") { sleepNs(500 * NS_PER_MS); }
        if (key == "empty") { return String.of("_\r\n"); }
        return String.of("*2\r\n$1\r\nk\r\n$1\r\nv\r\n");
    }
    if (name == "SCAN" || name == "HSCAN") {
        first: bool = all.contains("SCAN 0 ") || all.contains(" 0 MATCH");
        if (first) { return String.format("*2\r\n$1\r\n7\r\n{}", two); }
        return String.of("*2\r\n$1\r\n0\r\n*1\r\n$1\r\nc\r\n");
    }
    return String.of("-ERR unknown command\r\n");
}

// Answers one connection. `RAW x` sends x as it is, `CUT x` sends it and hangs up, `HUSH` says
// nothing. Returns when the client is done.
local unsafe serve inout c:TcpStream -> void {
    store: HashMap<String, String>;
    buf: String;
    args: Vec<String>;
    chunk: [u8; 4096];
    old: bool = false;
    queued: long = -1;                      // commands held since MULTI
    held: String;
    last: String;                           // the command before this one, its arguments joined
    watched: String;
    broken: bool = false;                   // a command of the transaction was refused
    loop {
        used: long = commandIn(&buf, &args);
        if (used == 0) {
            n: long = c.readSome(&chunk[..]);
            if (n <= 0) { return; }
            buf.pushStr(chunk[..n] as str);
            continue;
        }
        rest: String;
        unsafe { rest.pushStr(buf.view()[used..]); }
        buf = rest;
        name: String = args.at(0).clone();
        out: String;
        if (name == "LAST") { _ = c.writeStr(bulk(&last).view()); continue; }
        last.clear();
        for i in 0..args.len() {
            if (i > 0) { last.push(' '); }
            last.pushString(args.at(i));
        }
        if (name == "HELLO") {
            if (args.len() > 4 && args.at(3) == "old") { old = true; out = String.of("-ERR unknown command 'HELLO', with args beginning with: 'hunter2'\r\n"); }
            else if (args.len() > 2 && args.at(args.len() - 1) == "needauth") { out = String.of("-NOAUTH HELLO must be called with the client already authenticated\r\n"); }
            else if (args.len() > 4 && args.at(4) == "unset") { out = String.of("-ERR AUTH <password> called without any password configured for the default user\r\n"); }
            else if (args.len() > 4 && args.at(4) != "hunter2") { out = String.of("-WRONGPASS no such user or password\r\n"); }
            else { out = String.of("%2\r\n+server\r\n+fake\r\n+proto\r\n:3\r\n"); }
        }
        else if (name == "AUTH") {
            if (args.at(args.len() - 1) == "hunter2") { out = String.of("+OK\r\n"); }
            else { out = String.of("-WRONGPASS no\r\n"); }
        }
        else if (name == "MULTI" && watched == "forbidden") { out = String.of("-NOPERM this user has no permissions to run the 'multi' command\r\n"); }
        else if (name == "MULTI" && watched == "odd") { out = String.of("+QUEUED\r\n"); }
        else if (name == "MULTI") { queued = 0; broken = false; held.clear(); out = String.of("+OK\r\n"); }
        else if (name == "EXEC") {
            if (broken) { out = String.of("-EXECABORT Transaction discarded\r\n"); }
            else if (watched == "changing") { out = String.of("_\r\n"); }
            else { out = String.format("*{}\r\n{}", queued, held); }
            watched.clear();
            queued = -1;
        }
        else if (name == "WATCH") { watched = args.at(1).clone(); out = String.of("+OK\r\n"); }
        else if (name == "PING") { out = String.of("+PONG\r\n"); }
        else if (name == "SELECT") {
            if (args.at(1) == "99") { out = String.of("-ERR DB index is out of range\r\n"); }
            else if (args.at(1) == "98") { out = String.of("-NOAUTH Authentication required.\r\n"); }
            else { out = String.of("+OK\r\n"); }
        }
        else if (name == "SET") { store.put(args.at(1).clone(), args.at(2).clone()); out = String.of("+OK\r\n"); }
        else if (name == "GET") {
            if (args.at(1) == "aged") { out = String.of("|1\r\n+ttl\r\n:3\r\n$1\r\nv\r\n"); }
            else if (store.has(args.at(1).clone())) { out = bulk(store.at(args.at(1).clone())); }
            else if (old) { out = String.of("$-1\r\n"); }
            else { out = String.of("_\r\n"); }
        }
        else if (name == "DEL") { out = String.format(":{}\r\n", args.len() - 1); }
        else if (name == "LATE") { sleepNs(args.at(1).view().parseLong().unwrapOr(0) * NS_PER_MS); out = String.of("+late\r\n"); }
        else if (name == "BADQUEUE") { broken = true; out = String.of("-ERR wrong number of arguments\r\n"); queued -= 1; _ = c.writeStr(out.view()); queued += 1; continue; }
        else if (name == "RAW") { out = args.at(1).clone(); }
        else if (name == "CUT") { _ = c.writeStr(args.at(1).view()); c.close(); return; }
        else if (name == "HUSH") { continue; }
        else if (name == "SUBSCRIBE" && args.at(1) == "nope") { out = String.of("-NOPERM no access to the channel\r\n"); }
        else if (name == "SUBSCRIBE" && args.at(1) != "a") {
            out = String.format(">3\r\n$9\r\nsubscribe\r\n{}:1\r\n", bulk(args.at(1)));
            _ = c.writeStr(out.view());
            out.clear();
            if (args.at(1) == "late") {
                sleepNs(400 * NS_PER_MS);
                out = String.of(">3\r\n$7\r\nmessage\r\n$4\r\nlate\r\n$1\r\nx\r\n");
            }
            else if (args.at(1) == "bad") { out = String.of("-ERR boom\r\n"); }
            else if (args.at(1) == "inv") { out = String.of(">3\r\n$7\r\nmessage\r\n$3\r\ninv\r\n*1\r\n$1\r\nk\r\n"); }
        }
        else if (name == "PSUBSCRIBE") { out = String.format(">3\r\n$10\r\npsubscribe\r\n{}:1\r\n", bulk(args.at(1))); }
        else if (name == "PUNSUBSCRIBE") { out = String.of(">3\r\n$12\r\npunsubscribe\r\n$2\r\np*\r\n:0\r\n"); }
        else if (name == "SUBSCRIBE") {
            for i in 1..args.len() {
                out.pushString(String.format(">3\r\n$9\r\nsubscribe\r\n{}:{}\r\n", bulk(args.at(i)), i));
                if (i == 1) { out.pushStr(">3\r\n$7\r\nmessage\r\n$1\r\na\r\n$5\r\nfirst\r\n"); }
            }
            out.pushStr(">4\r\n$8\r\npmessage\r\n$2\r\nb*\r\n$2\r\nbb\r\n$6\r\nsecond\r\n");
        }
        else if (name == "UNSUBSCRIBE") {
            for i in 0..2 { out.pushString(String.format(">3\r\n$11\r\nunsubscribe\r\n$1\r\na\r\n:{}\r\n", 1 - i)); }
        }
        else {
            key: String;
            if (args.len() > 1) { key = args.at(1).clone(); }
            out = canned(&name, &key, &last, old);
        }
        if (queued >= 0 && !(name == "MULTI")) {
            held.pushString(out);
            queued += 1;
            out = String.of("+QUEUED\r\n");
        }
        _ = c.writeStr(out.view());
    }
}

local answering sink c:TcpStream -> void { unsafe { serve(&c); } }
local listen sink l:TcpListener -> void {
    loop {
        got: Result<(TcpStream, SocketAddr), OsError> = l.accept();
        if (got.isErr()) { return; }
        pair: (TcpStream, SocketAddr) = got.unwrap();
        t: Thread<void> = spawn(&answering, take(&pair.0));
        t.detach();
    }
}

local options port:long -> RedisOptions {
    o: RedisOptions;
    o.port = port;
    o.timeout = 300 * NS_PER_MS;
    return o;
}
// ─── the tests ──────────────────────────────────────────────────────────────

// A fake server of the test's own: the port it listens on.
local serving -> long {
    l: TcpListener = TcpListener.bind("127.0.0.1:0").unwrap();
    port: long = l.localAddr().unwrap().port();
    server: Thread<void> = spawn(&listen, l);
    server.detach();
    return port;
}
local open t:&Test port:long -> Redis {
    o: RedisOptions = options(port);
    r: Result<Redis, RedisError> = Redis.open(&o);
    match r {
        Ok(db) { return db; }
        Err(e) { t.fail(String.format("cannot open: {}", e)); t.stop(); }
    }
}
local said sink r:Result<RedisReply, RedisError> -> String {
    match r {
        Ok(v) { return String.format("{}", v); }
        Err(e) { return String.format("{}", e); }
    }
}
// Sends `bytes` as the whole reply: the client has to make `want` of it, and be able to go on or not
local answer t:&Test port:long verb:str bytes:str want:str goesOn:bool -> void {
    label: String = String.format("{} {}", verb, want);
    unsafe { t.case(label.view()); }
    db: Redis = open(t, port);
    got: String = said(db.command(verb, bytes));
    unsafe { checkContains!(t, got.view(), want); }
    open: bool = db.isOpen();
    check!(t, open == goesOn);
    if (!goesOn) {
        after: String = said(db.command("PING"));
        unsafe { checkContains!(t, after.view(), "the connection is unusable"); }
    }
}
// What the client answers to a command it has to say `want` to
local says t:&Test got:String want:str -> void {
    unsafe { checkContains!(t, got.view(), want); }
}

@test valuesAreSetReadAndDeletedByteForByte t:&Test -> void {
    db: Redis = open(t, serving());
    check!(t, db.protocol() == 3);
    r: Result<void, RedisError> = db.set("k", "a\r\nb\0c");
    checkOk!(t, r);
    g: Result<Option<String>, RedisError> = db.get("k");
    require!(t, g.isOk());
    same: bool = g.unwrap().unwrapOr(String.new()).eq("a\r\nb\0c");
    check!(t, same);
    none: Result<Option<String>, RedisError> = db.get("nothing");
    require!(t, none.isOk());
    missing: bool = none.unwrap().isSome();
    check!(t, !missing);
    key: String = String.of("n");
    _ = db.set(key, -12);
    got: String = said(db.command("GET", key));
    check!(t, got == String.of("\"-12\""));
    d: Result<long, RedisError> = db.del("a", key, 3);
    require!(t, d.isOk());
    gone: long = d.unwrap();
    check!(t, gone == 3);
    // a value that comes with attributes is still the value
    aged: Result<Option<String>, RedisError> = db.get("aged");
    require!(t, aged.isOk());
    value: bool = aged.unwrap().unwrapOr(String.new()).eq("v");
    check!(t, value);
    check!(t, db.isOpen());
}
@test aLongPipelineIsAnsweredInOrder t:&Test -> void {
    db: Redis = open(t, serving());
    p: RedisPipeline;
    for i in 0..20000 { p.command("SET", i, i * 3); }
    for i in 0..20000 { p.command("GET", i); }
    s: Result<Vec<RedisReply>, RedisError> = db.send(&p);
    require!(t, s.isOk());
    v: Vec<RedisReply> = s.unwrap();
    require!(t, v.len() == 40000);
    for i in 0..20000 {
        got: long = v.at(20000 + i).asLong().unwrapOr(-1);
        if (got != i * 3) { t.fail(String.format("GET {} answered {}", i, got)); break; }
    }
}
@test aTransactionGivesItsRepliesAndOneThatWouldEndEarlyIsNotSent t:&Test -> void {
    db: Redis = open(t, serving());
    _ = db.watch("k");
    tx: RedisPipeline;
    tx.command("SET", "x", 1);
    tx.command("GET", "x");
    e: Result<Option<Vec<RedisReply>>, RedisError> = db.exec(&tx);
    require!(t, e.isOk());
    done: Option<Vec<RedisReply>> = e.unwrap();
    require!(t, done.isSome());
    two: Vec<RedisReply> = done.unwrap();
    require!(t, two.len() == 2);
    one: long = two.at(1).asLong().unwrapOr(0);
    check!(t, one == 1);
    early: RedisPipeline;
    early.command("SET", "x", 5);
    early.command("exec");
    refused: bool = db.exec(&early).isErr();
    check!(t, refused);
    kept: String = said(db.command("GET", "x"));
    check!(t, kept == String.of("\"1\""));
    early.clear();
    early.command("GET", "x");
    again: bool = db.exec(&early).isErr();
    check!(t, !again);
}
@test commandsThatWouldUpsetTheConnectionAreRefused t:&Test -> void {
    db: Redis = open(t, serving());
    says(t, said(db.command("SUBSCRIBE", "x")), "RedisSubscriber");
    says(t, said(db.command("CLIENT", "reply", "off")), "CLIENT REPLY");
    unknown: String = said(db.command("NOPE"));
    check!(t, unknown == String.of("redis: ERR unknown command"));
    says(t, said(db.command("reset")), "HELLO and RESET");
    says(t, said(db.command("HELLO", 2)), "HELLO and RESET");
}
@test everyKindOfReplyIsRead t:&Test -> void {
    port: long = serving();
    answer(t, port, "RAW", "+fine\r\n", "fine", true);
    answer(t, port, "RAW", "-ERR no\r\n", "redis: ERR no", true);
    answer(t, port, "RAW", "!7\r\nERR a\r\n\r\n", "redis: ERR a", true);
    answer(t, port, "RAW", ":-9223372036854775808\r\n", "-9223372036854775808", true);
    answer(t, port, "RAW", ",-inf\r\n", "-inf", true);
    answer(t, port, "RAW", "#t\r\n", "true", true);
    answer(t, port, "RAW", "(123456789012345678901234567890\r\n", "123456789012345678901234567890", true);
    answer(t, port, "RAW", "=8\r\ntxt:abcd\r\n", "abcd", true);
    answer(t, port, "RAW", "*3\r\n$-1\r\n*-1\r\n_\r\n", "[(nil), (nil), (nil)]", true);
    answer(t, port, "RAW", "%1\r\n+k\r\n~1\r\n:1\r\n", "{k, (1)}", true);
    answer(t, port, "RAW", "|1\r\n+ttl\r\n:3\r\n*1\r\n:7\r\n", "[7]", true);
    answer(t, port, "RAW", ">2\r\n+invalidate\r\n*0\r\n+after\r\n", "after", true);
}
@test repliesThatAreTooLargeBrokenOrLateEndTheConnection t:&Test -> void {
    port: long = serving();
    answer(t, port, "RAW", "$999999999999\r\nabc", "larger than maxReply", false);
    answer(t, port, "RAW", "*999999999\r\n", "larger than maxReply", false);
    deep: String;
    for i in 0..100000 { deep.pushStr("*1\r\n"); }
    unsafe { answer(t, port, "RAW", deep.view(), "maxDepth", false); }
    answer(t, port, "RAW", "$3\r\nabcd\r\n", "not what a Redis server sends", false);
    answer(t, port, "RAW", "$-2\r\n", "not what a Redis server sends", false);
    answer(t, port, "RAW", ":1x\r\n", "not what a Redis server sends", false);
    answer(t, port, "RAW", "+a\nb\r\n", "does not end as it should", false);
    answer(t, port, "RAW", "?\r\n", "not what a Redis server sends", false);
    answer(t, port, "CUT", "$10\r\nabc", "closed the connection", false);
    answer(t, port, "CUT", "*2\r\n:1\r\n", "closed the connection", false);
    answer(t, port, "RAW", "$10\r\nabc", "no reply in time", false);
    answer(t, port, "HUSH", "", "no reply in time", false);
}
@test aReplyNobodyAskedForIsNotTakenForTheNextOne t:&Test -> void {
    db: Redis = open(t, serving());
    first: String = said(db.command("RAW", "+one\r\n+two\r\n"));
    check!(t, first == String.of("one"));
    says(t, said(db.command("GET", "k")), "more replies than were asked for");
    open: bool = db.isOpen();
    check!(t, !open);
}
@test loginTakesAPasswordAndFallsBackToAuthOnAServerWithoutHello t:&Test -> void {
    port: long = serving();
    o: RedisOptions = options(port);
    o.password = String.of("hunter2");
    o.db = 2;
    r: Result<Redis, RedisError> = Redis.open(&o);
    checkOk!(t, r);
    t.case("a server without HELLO: AUTH and RESP2");
    o.user = String.of("old");
    r2: Result<Redis, RedisError> = Redis.open(&o);
    match r2 {
        Ok(db) {
            check!(t, db.protocol() == 2);
            g: Result<Option<String>, RedisError> = db.get("nothing");
            require!(t, g.isOk());
            found: bool = g.unwrap().isSome();
            check!(t, !found);
        }
        Err(e) { t.fail(String.format("cannot open: {}", e)); }
    }
    t.case("a wrong password is refused and not repeated");
    o.user = String.new();
    o.password = String.of("wrong-one");
    r3: Result<Redis, RedisError> = Redis.open(&o);
    match r3 {
        Ok(db) { t.fail(String.of("the wrong password was accepted")); }
        Err(e) {
            code: bool = e.code().unwrapOr(String.new()).eq("WRONGPASS");
            check!(t, e.kind == RedisErrorKind.Login);
            check!(t, code);
            leaked: bool = e.message.contains("wrong-one");
            check!(t, !leaked);
        }
    }
}
@test anAddressIsReadAndABadOneRefused t:&Test -> void {
    u: Result<RedisOptions, RedisError> = RedisOptions.parse("rediss://ann:p%40ss%3Aw@example.org:7000/3");
    match u {
        Ok(x) {
            check!(t, x.tls);
            user: bool = x.user.eq("ann");
            check!(t, user);
            password: bool = x.password.eq("p@ss:w");
            check!(t, password);
            host: bool = x.host.eq("example.org");
            check!(t, host);
            check!(t, x.port == 7000);
            check!(t, x.db == 3);
        }
        Err(e) { t.fail(String.format("refused: {}", e)); }
    }
    short: Result<RedisOptions, RedisError> = RedisOptions.parse("redis://example.org");
    require!(t, short.isOk());
    plain: RedisOptions = short.unwrap();
    check!(t, plain.port == 6379 && !plain.tls && plain.db == 0 && plain.password.isEmpty());
    v6: Result<RedisOptions, RedisError> = RedisOptions.parse("redis://:a%40b@[::1]:7001");
    require!(t, v6.isOk());
    six: RedisOptions = v6.unwrap();
    bracketed: bool = six.host.eq("[::1]") && six.password.eq("a@b");
    check!(t, bracketed && six.port == 7001);
    bads: Vec<str> = vec!["redis://h:", "redis://u:1#x@h", "redis:h", "redis://::1", "http://x", "redis://h:0", "redis://h:99999", "redis://h/x", "redis://h?a=1", "localhost"];
    for bad in bads {
        t.case(bad);
        taken: bool = RedisOptions.parse(bad).isOk();
        check!(t, !taken);
    }
    t.case("nobody listening");
    nobody: Result<Redis, RedisError> = Redis.connect("redis://127.0.0.1:1");
    reached: bool = nobody.isOk();
    check!(t, !reached);
}
@test aSubscriberGetsWhatIsPublishedAndThenNothing t:&Test -> void {
    o: RedisOptions = options(serving());
    r: Result<RedisSubscriber, RedisError> = RedisSubscriber.open(&o);
    require!(t, r.isOk());
    s: RedisSubscriber = r.unwrap();
    subscribed: bool = s.subscribe("a", "c").isOk();
    check!(t, subscribed);
    wants: Vec<str> = vec!["a first ", "bb second b*"];
    for want in wants {
        t.case(want);
        m: Result<Option<RedisMessage>, RedisError> = s.receive(NS_PER_SEC);
        require!(t, m.isOk());
        x: Option<RedisMessage> = m.unwrap();
        require!(t, x.isSome());
        got: RedisMessage = x.unwrap();
        line: String = String.format("{} {} {}", got.channel, got.payload.unwrapOr(String.new()), got.pattern.unwrapOr(String.new()));
        check!(t, line == String.of(want));
    }
    t.case("nothing more");
    quiet: Result<Option<RedisMessage>, RedisError> = s.receive(20 * NS_PER_MS);
    require!(t, quiet.isOk());
    more: bool = quiet.unwrap().isSome();
    check!(t, !more);
    check!(t, s.isOpen());
    left: bool = s.unsubscribe().isOk();
    check!(t, left);
}

@test aServerThatSaysNothingIsLeftAfterConnectTimeout t:&Test -> void {
    l: TcpListener = TcpListener.bind("127.0.0.1:0").unwrap();
    o: RedisOptions;
    o.port = l.localAddr().unwrap().port();
    o.timeout = 0;
    o.connectTimeout = 300 * NS_PER_MS;
    r: Result<Redis, RedisError> = Redis.open(&o);
    gaveUp: bool = r.isErr();
    check!(t, gaveUp);
}
// 0.0.0.0 reaches the fake server on this computer and is not a loopback address
@test aPasswordIsNotSentUnencryptedToAnotherAddress t:&Test -> void {
    o: RedisOptions = options(serving());
    o.host = String.of("0.0.0.0");
    o.password = String.of("secret");
    r: Result<Redis, RedisError> = Redis.open(&o);
    match r {
        Ok(db) { t.fail(String.of("the password was sent")); }
        Err(e) { usage: bool = e.kind == RedisErrorKind.Usage; check!(t, usage); }
    }
}
@test multiCannotBeSentByHand t:&Test -> void {
    db: Redis = open(t, serving());
    r: Result<RedisReply, RedisError> = db.command("MULTI");
    refusedIt: bool = r.isErr();
    check!(t, refusedIt);
    r = db.command("SET", "k", "v");
    checkOk!(t, r);
}

// ─── the typed commands ─────────────────────────────────────────────────────

// The command the server got just before this call, its arguments joined with spaces
local lastSent t:&Test inout db:Redis want:str -> void {
    r: Result<RedisReply, RedisError> = db.command("LAST");
    require!(t, r.isOk());
    got: String = r.unwrap().asString().unwrapOr(String.new());
    if (!got.eq(want)) { t.fail(String.format("sent '{}', not '{}'", got, want)); }
}
local texts v:&Vec<String> -> String {
    s: String;
    for i in 0..v.len() { if (i > 0) { s.push(' '); } s.pushString(v.at(i)); }
    return s;
}
local num sink r:Result<long, RedisError> -> long {
    match r { Ok(n) { return n; } Err(_) { return -999; } }
}
local yes sink r:Result<bool, RedisError> -> long {
    match r { Ok(b) { if (b) { return 1; } return 0; } Err(_) { return -999; } }
}
local text sink r:Result<Option<String>, RedisError> -> String {
    match r { Ok(v) { return v.unwrapOr(String.of("(none)")); } Err(e) { return String.format("{}", e); } }
}
local list sink r:Result<Vec<String>, RedisError> -> String {
    match r { Ok(v) { return texts(&v); } Err(e) { return String.format("{}", e); } }
}
local is t:&Test got:String want:str -> void { if (!got.eq(want)) { t.fail(String.format("got '{}', not '{}'", got, want)); } }

@test stringAndKeyCommandsSendAndReadWhatTheyShould t:&Test -> void {
    db: Redis = open(t, serving());
    checkOk!(t, db.ping());
    m: Result<Vec<Option<String>>, RedisError> = db.mget("a", "b");
    require!(t, m.isOk());
    two: Vec<Option<String>> = m.unwrap();
    require!(t, two.len() == 2);
    check!(t, two.at(0).isSome() && two.at(1).isNone());
    lastSent(t, &db, "MGET a b");
    check!(t, num(db.exists("a", "a")) == 1);
    check!(t, yes(db.persist("k")) == 0);
    lastSent(t, &db, "PERSIST k");
    check!(t, num(db.incr("n")) == 5);
    check!(t, num(db.decr("n")) == 3);
    check!(t, num(db.incrBy("n", -4)) == 10);
    lastSent(t, &db, "INCRBY n -4");
    check!(t, num(db.publish("news", 7)) == 3);
    lastSent(t, &db, "PUBLISH news 7");
    checkOk!(t, db.watch("a", 2));
    lastSent(t, &db, "WATCH a 2");
    checkOk!(t, db.unwatch());
}
@test hashListAndSetCommandsSendAndReadWhatTheyShould t:&Test -> void {
    db: Redis = open(t, serving());
    check!(t, num(db.hset("h", "f", 1)) == 1);
    lastSent(t, &db, "HSET h f 1");
    is(t, text(db.hget("h", "f")), "v");
    check!(t, num(db.hdel("h", "f", "g")) == 1);
    lastSent(t, &db, "HDEL h f g");
    check!(t, yes(db.hexists("h", "f")) == 1);
    check!(t, num(db.hlen("h")) == 2);
    check!(t, num(db.hincrBy("h", "f", 2)) == 4);
    all: Result<HashMap<String, String>, RedisError> = db.hgetAll("h");
    require!(t, all.isOk());
    h: HashMap<String, String> = all.unwrap();
    check!(t, h.len() == 1 && h.has(String.of("f")));
    check!(t, num(db.lpush("l", "a", "b")) == 2);
    lastSent(t, &db, "LPUSH l a b");
    check!(t, num(db.rpush("l", 1)) == 3);
    lastSent(t, &db, "RPUSH l 1");
    is(t, text(db.lpop("l")), "v");
    is(t, text(db.rpop("l")), "(none)");
    check!(t, num(db.llen("l")) == 2);
    is(t, list(db.lrange("l", 0, -1)), "a b");
    lastSent(t, &db, "LRANGE l 0 -1");
    check!(t, num(db.sadd("s", "a", "b")) == 2);
    check!(t, num(db.srem("s", "a")) == 1);
    lastSent(t, &db, "SREM s a");
    is(t, list(db.smembers("s")), "a b");
    check!(t, yes(db.sismember("s", "z")) == 0);
    check!(t, num(db.scard("s")) == 2);
}
local sortedSets t:&Test inout db:Redis -> void {
    check!(t, num(db.zadd("z", 1.5, "a")) == 1);
    lastSent(t, &db, "ZADD z 1.5 a");
    check!(t, num(db.zrem("z", "a", "b")) == 1);
    s: Result<Option<f64>, RedisError> = db.zscore("z", "a");
    require!(t, s.isOk());
    check!(t, s.unwrap().unwrapOr(0.0) == 1.5);
    up: Result<f64, RedisError> = db.zincrBy("z", 2.0, "a");
    require!(t, up.isOk());
    check!(t, up.unwrap().isInfinite());
    r: Result<Option<long>, RedisError> = db.zrank("z", "a");
    require!(t, r.isOk());
    check!(t, r.unwrap().unwrapOr(-1) == 0);
    check!(t, num(db.zcard("z")) == 2);
    is(t, list(db.zrange("z", 0, -1)), "a b");
    w: Result<Vec<(String, f64)>, RedisError> = db.zrangeWithScores("z", 0, -1);
    require!(t, w.isOk());
    v: Vec<(String, f64)> = w.unwrap();
    require!(t, v.len() == 2);
    b: bool = v.at(1).0.eq("b");
    check!(t, b && v.at(1).1 == 2.5);
}
@test sortedSetCommandsWorkInBothProtocols t:&Test -> void {
    port: long = serving();
    o: RedisOptions = options(port);
    db: Redis = open(t, port);
    sortedSets(t, &db);
    t.case("RESP2");
    o.protocol = 2;
    r: Result<Redis, RedisError> = Redis.open(&o);
    require!(t, r.isOk());
    old: Redis = r.unwrap();
    check!(t, old.protocol() == 2);
    t.case("a server without HELLO");
    o.protocol = 0;
    o.user = String.of("old");
    o.password = String.of("hunter2");
    r2: Result<Redis, RedisError> = Redis.open(&o);
    require!(t, r2.isOk());
    older: Redis = r2.unwrap();
    sortedSets(t, &older);
}
@test scanningGoesThroughEveryPage t:&Test -> void {
    db: Redis = open(t, serving());
    s: RedisScan = RedisScan.of("user:*");
    check!(t, !s.isDone());
    is(t, list(db.scan(&s)), "a b");
    lastSent(t, &db, "SCAN 0 MATCH user:* COUNT 100");
    check!(t, !s.isDone());
    is(t, list(db.scan(&s)), "c");
    lastSent(t, &db, "SCAN 7 MATCH user:* COUNT 100");
    check!(t, s.isDone());
    h: RedisScan = RedisScan.of("*").withCount(25);
    is(t, list(db.scanKey("HSCAN", "h", &h)), "a b");
    lastSent(t, &db, "HSCAN h 0 MATCH * COUNT 25");
    z: RedisScan = RedisScan.of("*").withCount(0);
    _ = db.scan(&z);
    lastSent(t, &db, "SCAN 0 MATCH * COUNT 100");
}
@test timesAreInNanosecondsAndRoundedUpToMilliseconds t:&Test -> void {
    db: Redis = open(t, serving());
    check!(t, yes(db.expire("k", NS_PER_SEC + 500 * NS_PER_MS + 1)) == 1);
    lastSent(t, &db, "PEXPIRE k 1501");
    _ = db.expire("k", 0);
    lastSent(t, &db, "PEXPIRE k 0");
    how: RedisSet;
    how.expireAfter = NS_PER_MS + 1;
    how.onlyNew = true;
    check!(t, yes(db.setWith("k", "v", &how)) == 1);
    lastSent(t, &db, "SET k v PX 2 NX");
    how.expireAfter = NO_LIMIT;
    how.onlyNew = false;
    how.onlyOld = true;
    how.keepTtl = true;
    check!(t, yes(db.setWith("k", "v", &how)) == 1);
    lastSent(t, &db, "SET k v XX KEEPTTL");
    t.case("ttl");
    keys: Vec<str> = vec!["gone", "kept", "k", "huge"];
    wants: Vec<long> = vec![-2, -1, 1500 * NS_PER_MS, NO_LIMIT / NS_PER_MS * NS_PER_MS];
    for i in 0..4 {
        r: Result<RedisTtl, RedisError> = db.ttl(keys.get(i));
        require!(t, r.isOk());
        got: long = -3;
        match r.unwrap() { Missing { got = -2; } Forever { got = -1; } Left(ns) { got = ns; } _ { } }
        check!(t, got == wants.get(i));
    }
    check!(t, db.ttl("odd").isErr());
}
@test blpopWaitsAsLongAsItIsToldTo t:&Test -> void {
    port: long = serving();
    o: RedisOptions = options(port);
    r: Result<Redis, RedisError> = Redis.open(&o);
    require!(t, r.isOk());
    db: Redis = r.unwrap();
    is(t, text(db.blpop("q", 0)), "v");
    lastSent(t, &db, "BLPOP q 0.300");
    is(t, text(db.blpop("empty", 2 * NS_PER_SEC)), "(none)");
    lastSent(t, &db, "BLPOP empty 2");
    is(t, text(db.blpop("q", NS_PER_SEC + 1)), "v");
    lastSent(t, &db, "BLPOP q 1.001");
    t.case("a reply later than the usual timeout");
    is(t, text(db.blpop("slow", NO_LIMIT)), "v");
    lastSent(t, &db, "BLPOP slow 0");
    is(t, text(db.blpop("slow", NS_PER_SEC)), "v");
    check!(t, db.isOpen());
}

// The kind of the error, or None for a reply
local kindOfReply sink r:Result<RedisReply, RedisError> -> Option<RedisErrorKind> {
    match r { Ok(_) { return Option.None; } Err(e) { return Option.Some(e.kind); } }
}
local failed t:&Test sink r:Result<RedisReply, RedisError> want:RedisErrorKind -> void {
    k: Option<RedisErrorKind> = kindOfReply(r);
    require!(t, k.isSome());
    check!(t, k.unwrap() == want);
}

@test theTimeoutsMayBeLeftOutSetOrLifted t:&Test -> void {
    port: long = serving();
    o: RedisOptions = options(port);
    o.timeout = 100 * NS_PER_MS;
    r: Result<Redis, RedisError> = Redis.open(&o);
    require!(t, r.isOk());
    db: Redis = r.unwrap();
    t.case("a longer wait for one command");
    check!(t, db.commandWithin(NO_LIMIT, "LATE", 300).isOk());
    check!(t, db.commandWithin(5 * NS_PER_SEC, "LATE", 300).isOk());
    t.case("no extra wait");
    failed(t, db.commandWithin(0, "LATE", 400), RedisErrorKind.Timeout);
    check!(t, !db.isOpen());
    failed(t, db.command("PING"), RedisErrorKind.Connection);
    t.case("0 is the default and not no time at all; NO_LIMIT is none");
    lifted: Vec<long> = vec![0, NO_LIMIT];
    for limit in lifted {
        o.timeout = limit;
        o.connectTimeout = limit;
        r2: Result<Redis, RedisError> = Redis.open(&o);
        require!(t, r2.isOk());
        d2: Redis = r2.unwrap();
        check!(t, d2.command("LATE", 300).isOk());
    }
    t.case("a literal with everything else left out");
    bare: RedisOptions = RedisOptions { port: port };
    r3: Result<Redis, RedisError> = Redis.open(&bare);
    require!(t, r3.isOk());
    d3: Redis = r3.unwrap();
    check!(t, d3.protocol() == 3);
    check!(t, d3.command("LATE", 100).isOk());
}

// Sends garbage to whoever connects and hangs up
local garbling sink l:TcpListener -> void {
    got: Result<(TcpStream, SocketAddr), OsError> = l.accept();
    if (got.isErr()) { return; }
    pair: (TcpStream, SocketAddr) = got.unwrap();
    c: TcpStream = take(&pair.0);
    chunk: [u8; 4096];
    _ = c.readSome(&chunk[..]);         // the client's hello; bytes before it are another error
    _ = c.writeStr("this is not TLS\r\n");
    c.close();
}
local openError t:&Test o:&RedisOptions want:RedisErrorKind -> RedisError {
    r: Result<Redis, RedisError> = Redis.open(o);
    match r {
        Ok(_) { t.fail(String.of("it opened")); t.stop(); }
        Err(e) { check!(t, e.kind == want); return e; }
    }
}
@test everyKindOfErrorCanBeToldApart t:&Test -> void {
    port: long = serving();
    o: RedisOptions = options(port);
    t.case("Server");
    db: Redis = open(t, port);
    r: Result<RedisReply, RedisError> = db.command("NOPE");
    match r {
        Ok(_) { t.fail(String.of("accepted")); }
        Err(e) {
            check!(t, e.kind == RedisErrorKind.Server);
            code: bool = e.code().unwrapOr(String.new()).eq("ERR");
            check!(t, code && e.os.isNone() && e.tls.isNone());
        }
    }
    check!(t, db.isOpen());
    t.case("Usage");
    u: Result<RedisReply, RedisError> = db.command();
    match u {
        Ok(_) { t.fail(String.of("accepted")); }
        Err(e) { check!(t, e.kind == RedisErrorKind.Usage && e.code().isNone()); }
    }
    none: Vec<String>;
    failed(t, db.commandList(&none), RedisErrorKind.Usage);
    upset: Vec<str> = vec!["MULTI", "exec", "Discard", "SUBSCRIBE", "monitor"];
    for name in upset {
        t.case(name);
        failed(t, db.command(name), RedisErrorKind.Usage);
        p: RedisPipeline;
        p.command(name);
        check!(t, db.send(&p).isErr());
        check!(t, db.exec(&p).isErr());
    }
    t.case("Unexpected");
    g: Result<long, RedisError> = db.incr("wrong");
    match g {
        Ok(_) { t.fail(String.of("accepted")); }
        Err(e) { check!(t, e.kind == RedisErrorKind.Unexpected); }
    }
    check!(t, db.isOpen());
    t.case("TooLarge");
    o.maxReply = 1000;
    r2: Result<Redis, RedisError> = Redis.open(&o);
    require!(t, r2.isOk());
    small: Redis = r2.unwrap();
    failed(t, small.command("RAW", "$2000\r\n"), RedisErrorKind.TooLarge);
    o.maxReply = 0;
    o.maxDepth = 1;
    r3: Result<Redis, RedisError> = Redis.open(&o);
    require!(t, r3.isOk());
    flat: Redis = r3.unwrap();
    failed(t, flat.command("RAW", "*1\r\n*1\r\n:1\r\n"), RedisErrorKind.TooLarge);
    o.maxDepth = 0;
    t.case("Protocol");
    d4: Redis = open(t, port);
    failed(t, d4.command("RAW", "?\r\n"), RedisErrorKind.Protocol);
    t.case("Connection while running");
    d5: Redis = open(t, port);
    failed(t, d5.command("CUT", "$10\r\nabc"), RedisErrorKind.Connection);
    t.case("Connection when nobody listens");
    o.port = 1;
    e: RedisError = openError(t, &o, RedisErrorKind.Connection);
    check!(t, e.os.isSome());
    t.case("Tls");
    l: TcpListener = TcpListener.bind("127.0.0.1:0").unwrap();
    o.port = l.localAddr().unwrap().port();
    server: Thread<void> = spawn(&garbling, l);
    server.detach();
    o.tls = true;
    e = openError(t, &o, RedisErrorKind.Tls);
    check!(t, e.tls.isSome());
    t.case("Timeout during the handshake");
    silent: TcpListener = TcpListener.bind("127.0.0.1:0").unwrap();
    o.port = silent.localAddr().unwrap().port();
    o.connectTimeout = 200 * NS_PER_MS;
    _ = openError(t, &o, RedisErrorKind.Timeout);
}
@test whatTheServerRefusesAtTheStartIsToldApart t:&Test -> void {
    port: long = serving();
    o: RedisOptions = options(port);
    t.case("wrong password without HELLO");
    o.password = String.of("wrong");
    o.protocol = 2;
    _ = openError(t, &o, RedisErrorKind.Login);
    t.case("a password is wanted");
    o.password = String.new();
    o.protocol = 0;
    o.clientName = String.of("needauth");
    e: RedisError = openError(t, &o, RedisErrorKind.Login);
    code: bool = e.code().unwrapOr(String.new()).eq("NOAUTH");
    check!(t, code);
    t.case("no such database");
    o.clientName = String.new();
    o.db = 99;
    _ = openError(t, &o, RedisErrorKind.Server);
    t.case("wants a password only at SELECT");
    o.db = 98;
    o.protocol = 2;
    _ = openError(t, &o, RedisErrorKind.Login);
    t.case("a client name refused");
    o.db = 0;
    o.clientName = String.of("x");
    _ = openError(t, &o, RedisErrorKind.Server);
    t.case("a password where none is set");
    o.protocol = 0;
    o.clientName = String.new();
    o.password = String.of("unset");
    _ = openError(t, &o, RedisErrorKind.Login);
    o.password = String.new();
    t.case("no such protocol");
    o.db = 0;
    o.protocol = 4;
    _ = openError(t, &o, RedisErrorKind.Usage);
}
// The same computer by each of its names takes a password without TLS, and so does another one
// when the program says so
@test aPasswordGoesUnencryptedOnlyWhereAllowed t:&Test -> void {
    port: long = serving();
    hosts: Vec<str> = vec!["127.0.0.1", "localhost", "LocalHost"];
    for host in hosts {
        t.case(host);
        o: RedisOptions = options(port);
        o.host = String.of(host);
        o.password = String.of("hunter2");
        check!(t, Redis.open(&o).isOk());
    }
    t.case("another address of the loopback net, where nobody listens");
    far: RedisOptions = options(1);
    far.password = String.of("hunter2");
    far.host = String.of("127.0.0.2");
    _ = openError(t, &far, RedisErrorKind.Connection);
    t.case("a name that only begins like one");
    far.host = String.of("127.0.0.1.example.invalid");
    _ = openError(t, &far, RedisErrorKind.Usage);
    t.case("::1");
    bound: Result<TcpListener, OsError> = TcpListener.bind("[::1]:0");
    require!(t, bound.isOk());
    l: TcpListener = bound.unwrap();
    six: long = l.localAddr().unwrap().port();
    server: Thread<void> = spawn(&listen, l);
    server.detach();
    url: String = String.format("redis://:hunter2@[::1]:{}", six);
    unsafe { check!(t, Redis.connect(url.view()).isOk()); }
    t.case("another address");
    o: RedisOptions = options(port);
    o.host = String.of("0.0.0.0");
    o.password = String.of("hunter2");
    o.allowCleartext = false;
    _ = openError(t, &o, RedisErrorKind.Usage);
    o.allowCleartext = true;
    check!(t, Redis.open(&o).isOk());
}
@test pipelinesAndRepliesHaveTheirOwnMethods t:&Test -> void {
    db: Redis = open(t, serving());
    p: RedisPipeline;
    args: Vec<String>;
    args.push(String.of("SET"));
    args.push(String.of("k"));
    args.push(String.of("12"));
    p.commandList(&args);
    p.command("GET", "k");
    p.command("NOPE");
    check!(t, p.len() == 3);
    for round in 0..2 {
        s: Result<Vec<RedisReply>, RedisError> = db.send(&p);
        require!(t, s.isOk());
        v: Vec<RedisReply> = s.unwrap();
        require!(t, v.len() == 3);
        check!(t, v.at(1).asLong().unwrapOr(0) == 12);
        check!(t, v.at(1).asF64().unwrapOr(0.0) == 12.0);
        check!(t, v.at(2).isError() && !v.at(1).isError() && !v.at(1).isNil());
        check!(t, v.at(1).asBool().isNone() && v.at(1).len() == 0);
    }
    p.clear();
    check!(t, p.len() == 0);
    list: Vec<String>;
    list.push(String.of("GET"));
    list.push(String.of("k"));
    one: Result<RedisReply, RedisError> = db.commandList(&list);
    require!(t, one.isOk());
    value: bool = one.unwrap().asString().unwrapOr(String.new()).eq("12");
    check!(t, value);
    a: Result<RedisReply, RedisError> = db.command("RAW", "*2\r\n:1\r\n#f\r\n");
    require!(t, a.isOk());
    reply: RedisReply = a.unwrap();
    check!(t, reply.len() == 2);
    items: Vec<RedisReply> = reply.intoItems();
    require!(t, items.len() == 2);
    check!(t, items.at(0).asBool().unwrapOr(false) && !items.at(1).asBool().unwrapOr(true));
    n: Result<RedisReply, RedisError> = db.command("RAW", "_\r\n");
    require!(t, n.isOk());
    nothing: RedisReply = n.unwrap();
    check!(t, nothing.isNil() && nothing.asString().isNone());
    start: RedisReply = RedisReply.new();
    check!(t, start.isNil());
}
@test aTransactionSaysWhenNothingWasDone t:&Test -> void {
    db: Redis = open(t, serving());
    p: RedisPipeline;
    p.command("SET", "x", 1);
    checkOk!(t, db.watch("changing"));
    r: Result<Option<Vec<RedisReply>>, RedisError> = db.exec(&p);
    require!(t, r.isOk());
    check!(t, r.unwrap().isNone());
    p.command("BADQUEUE");
    r2: Result<Option<Vec<RedisReply>>, RedisError> = db.exec(&p);
    match r2 {
        Ok(_) { t.fail(String.of("it ran")); }
        Err(e) { check!(t, e.kind == RedisErrorKind.Server); }
    }
    check!(t, db.isOpen());
}
@test pushesAreKeptAndAClosedConnectionStaysClosed t:&Test -> void {
    db: Redis = open(t, serving());
    r: Result<RedisReply, RedisError> = db.command("RAW", ">2\r\n+invalidate\r\n_\r\n+after\r\n");
    require!(t, r.isOk());
    kept: Vec<RedisReply> = db.takePushes();
    check!(t, kept.len() == 1);
    again: Vec<RedisReply> = db.takePushes();
    check!(t, again.len() == 0);
    db.close();
    check!(t, !db.isOpen());
    failed(t, db.command("PING"), RedisErrorKind.Connection);
}

// ─── more about subscribing ─────────────────────────────────────────────────

local subscriber t:&Test o:&RedisOptions -> RedisSubscriber {
    r: Result<RedisSubscriber, RedisError> = RedisSubscriber.open(o);
    match r {
        Ok(s) { return s; }
        Err(e) { t.fail(String.format("cannot open: {}", e)); t.stop(); }
    }
}
local nextMessage t:&Test inout s:RedisSubscriber timeout:long -> RedisMessage {
    r: Result<Option<RedisMessage>, RedisError> = s.receive(timeout);
    require!(t, r.isOk());
    x: Option<RedisMessage> = r.unwrap();
    require!(t, x.isSome());
    return x.unwrap();
}
@test receiveWaitsAsLongAsItIsTold t:&Test -> void {
    o: RedisOptions = options(serving());
    o.timeout = 150 * NS_PER_MS;
    s: RedisSubscriber = subscriber(t, &o);
    checkOk!(t, s.subscribe("late"));
    r: Result<Option<RedisMessage>, RedisError> = s.receive(0);
    require!(t, r.isOk());
    check!(t, r.unwrap().isNone() && s.isOpen());
    m: RedisMessage = nextMessage(t, &s, NO_LIMIT);
    late: bool = m.channel.eq("late");
    check!(t, late && m.pattern.isNone() && m.payload.isSome());
}
@test aSubscriberReportsErrorsAndPayloadsThatAreNoText t:&Test -> void {
    port: long = serving();
    o: RedisOptions = options(port);
    s: RedisSubscriber = subscriber(t, &o);
    r: Result<void, RedisError> = s.subscribe("nope");
    match r {
        Ok(_) { t.fail(String.of("accepted")); }
        Err(e) { check!(t, e.kind == RedisErrorKind.Server); }
    }
    r = s.subscribe();
    match r {
        Ok(_) { t.fail(String.of("accepted")); }
        Err(e) { check!(t, e.kind == RedisErrorKind.Usage); }
    }
    checkOk!(t, s.psubscribe("p*"));
    checkOk!(t, s.punsubscribe("p*"));
    checkOk!(t, s.subscribe("inv"));
    m: RedisMessage = nextMessage(t, &s, NS_PER_SEC);
    check!(t, m.payload.isNone());
    checkOk!(t, s.subscribe("bad"));
    e: Result<Option<RedisMessage>, RedisError> = s.receive(NS_PER_SEC);
    match e {
        Ok(_) { t.fail(String.of("the error was passed over")); }
        Err(x) { check!(t, x.kind == RedisErrorKind.Server); }
    }
    check!(t, s.isOpen());
    s.close();
    check!(t, !s.isOpen());
    t.case("by address");
    url: String = String.format("redis://127.0.0.1:{}", port);
    unsafe { check!(t, RedisSubscriber.connect(url.view()).isOk()); }
}

// ─── what a review found ────────────────────────────────────────────────────

@test nothingRunsWhenTheServerRefusesMulti t:&Test -> void {
    db: Redis = open(t, serving());
    checkOk!(t, db.watch("forbidden"));
    p: RedisPipeline;
    p.command("SET", "x", 1);
    r: Result<Option<Vec<RedisReply>>, RedisError> = db.exec(&p);
    match r {
        Ok(_) { t.fail(String.of("it ran")); }
        Err(e) { check!(t, e.kind == RedisErrorKind.Server); }
    }
    x: Result<Option<String>, RedisError> = db.get("x");
    is(t, text(x), "(none)");
}
@test aReplyThatIsNoListIsNotAnEmptyOne t:&Test -> void {
    db: Redis = open(t, serving());
    a: Result<Vec<String>, RedisError> = db.lrange("wrong", 0, -1);
    match a { Ok(_) { t.fail(String.of("lrange took it")); } Err(e) { check!(t, e.kind == RedisErrorKind.Unexpected); } }
    b: Result<Vec<Option<String>>, RedisError> = db.mget("wrong");
    match b { Ok(_) { t.fail(String.of("mget took it")); } Err(e) { check!(t, e.kind == RedisErrorKind.Unexpected); } }
    c: Result<Vec<Option<String>>, RedisError> = db.mget("a", "b", "c");         // the server answers two
    match c { Ok(_) { t.fail(String.of("mget took too few")); } Err(e) { check!(t, e.kind == RedisErrorKind.Unexpected); } }
    d: Result<Vec<(String, f64)>, RedisError> = db.zrangeWithScores("wrong", 0, -1);
    match d { Ok(_) { t.fail(String.of("zrangeWithScores took it")); } Err(e) { check!(t, e.kind == RedisErrorKind.Unexpected); } }
    check!(t, db.isOpen());
}
@test messagesNobodyReceivesAreBounded t:&Test -> void {
    o: RedisOptions = options(serving());
    o.maxReply = 4000;
    s: RedisSubscriber = RedisSubscriber.open(&o).unwrap();
    full: bool = false;
    for i in 0..100 {
        r: Result<void, RedisError> = s.subscribe("a");
        match r { Ok(_) { } Err(e) { full = e.kind == RedisErrorKind.TooLarge; break; } }
    }
    check!(t, full);
}
@test anAnswerToMultiThatIsNotOkEndsTheConnection t:&Test -> void {
    db: Redis = open(t, serving());
    checkOk!(t, db.watch("odd"));
    p: RedisPipeline;
    p.command("SET", "x", 1);
    r: Result<Option<Vec<RedisReply>>, RedisError> = db.exec(&p);
    match r {
        Ok(_) { t.fail(String.of("it ran")); }
        Err(e) { check!(t, e.kind == RedisErrorKind.Unexpected); }
    }
    check!(t, !db.isOpen());
}
