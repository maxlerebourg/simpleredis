# simpleredis
Minimal go redis with only `get`, `mget`, `set` and `delete` operation.  
It supports password authentication with redis.
With **NO** external dependencies.

## Example
```go
import simpleredis "github.com/maxlerebourg/simpleredis"

var redis simpleredis.SimpleRedis

redis.Init("redis:6379", "", "") // redisHost, redisPass, redisDatabase

err := redis.Set("test", []bytes("whatever"), 60),  // Set key "test" with "whatever" for 60 seconds
if err != nil {
  ...
}
val, err := redis.Get("test") // get key test
if err != nil {
  // err could be only redis:unreachable, redis:miss or redis:timeout available in simpleredis.RedisUnreachable
  ...
}
vals, err := redis.MGet([]string{"test", "missing"}) // one round-trip; missing keys are nil
if err != nil {
  ...
}
err = redis.Del("test")
if err != nil {
  ...
}
```

## Author
Max Lerebourg @ [Primadviz.com](https://primadviz.com)
Mathieu Hanotaux
