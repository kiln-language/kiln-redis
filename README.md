# redis

A Redis client for Kiln: RESP3 (RESP2 for older servers), TLS, pipelines, transactions and
publish/subscribe.

```
#include <stdlib::{core, io, string, option, result}>
#include <redis::redis>

local run -> Result<void, RedisError> {
    db: Redis = Redis.connect("redis://127.0.0.1:6379")?;
    db.set("greeting", "hello")?;
    v: Option<String> = db.get("greeting")?;
    println("{}", v.unwrapOr(String.of("(not there)")));
    db.command("ZADD", "scores", 12.5, "ann")?;        // any command, any arguments
    return Result.Ok();
}

main -> int {
    match run() {
        Ok(_) { return 0; }
        Err(e) { eprintln("{}", e); return 1; }
    }
}
```

Times are in nanoseconds. Where a time limit is taken, 0 is the default and `NO_LIMIT` is none.

A password is only sent without TLS to this computer (`localhost`, `127.x.x.x`, `::1`); use
`rediss://`, or set `RedisOptions.allowCleartext` for a network you trust.

Not there yet: cluster redirection, sentinel, sharded publish/subscribe, Unix sockets, reconnecting.

## Installing

    kiln add redis

needs Kiln (https://github.com/kiln-language/kiln).

## Tests

    bash tests/run.sh [compiler]

runs them against a fake server on this computer; no Redis is needed.

## License

Mozilla Public License 2.0, see [LICENSE](LICENSE).
