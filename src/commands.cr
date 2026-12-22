require "./value"
require "./commands/hash"
require "./commands/list"
require "./commands/set"
require "./commands/sorted_set"
require "./commands/stream"
require "./commands/geo"
require "./commands/hyperloglog"
require "./commands/vector"

module Redis
  # All Redis commands are defined in this module. Any paradigm that needs to
  # use these commands simply overrides `run`, which takes a single `command`
  # object, which must be an `Enumerable`.
  #
  # TODO: Add more Redis commands from https://redis.io/commands
  module Commands
    include Commands::Hash
    include Commands::List
    include Commands::Set
    include Commands::SortedSet
    include Commands::Stream
    include Commands::Geo
    include Commands::HyperLogLog
    include Commands::Vector

    # Execute the given command and return the result from the server. Commands
    # must be an `Enumerable` and its `size` method must be re-entrant.
    #
    # ```
    # run({"set", "foo", "bar"})
    # ```
    abstract def run(command)

    # Get the keys whose names follow the specified glob pattern. If a pattern
    # is not specified, it will return all keys by default. Be careful when
    # using this command on Redis servers with a lot of traffic and millions
    # of keys.
    #
    # ```
    # redis.keys       # => ["foo", "bar", "baz"]
    # redis.keys("f*") # => ["foo"]
    # redis.keys("b*") # => ["bar", "baz"]
    # ```
    def keys(pattern = "*")
      run({"keys", pattern})
    end

    # Sets the value stored at `key` to `value`, expiring at the given `Time` with millisecond precision.
    def set(key, value, *, ex : Time, nx = false, xx = false, keepttl = false, get = false)
      set key, value, ex: ex - Time.utc, nx: nx, xx: xx, keepttl: keepttl, get: get
    end

    # Sets the value stored at `key` to `value`, expiring after the given `Time::Span` with millisecond precision.
    def set(key, value, *, ex : Time::Span, nx = false, xx = false, keepttl = false, get = false)
      set key, value, px: ex.total_milliseconds.to_i64, nx: nx, xx: xx, keepttl: keepttl, get: get
    end

    # Set the value stored at `key` to `value`, optionally specifying expiration.
    #
    # - `nx`: Only set this key if it does not exist (mnemonic: "nx" = it does "not exist")
    # - `xx`: only set this key if it does exist (mnemonic: "xx" = it "exists exists" — look, I don't make the rules)
    # - `get`: Return the previous value stored in `key`, providing the functionality in [`GETSET`](https://redis.io/docs/latest/commands/getset/)
    # - `ex`: TTL in seconds (mnemonic: "ex" = "expiration")
    # - `px`: TTL in milliseconds
    # - `keepttl`: If there is a TTL already set on the key, retain that TTL instead of overwriting it
    #
    # ```
    # redis.set "foo", "bar", ex: 1
    # redis.get("foo") # => "bar"
    # sleep 1.second
    # redis.get("foo") # => nil
    #
    # # Does not overwrite when `nx` is truthy
    # redis.set "foo", "1", nx: true # => "OK"
    # redis.set "foo", "2", nx: true # => nil
    #
    # # Does not create a key when `xx` is truthy
    # redis.del "update-only"
    # redis.set "update-only", "this will not be set", xx: true # => nil
    #
    # # Returns the previous value when `get` is truthy
    # redis.set "key", "value"                # => "OK"
    # redis.set "key", "new-value", get: true # => "value"
    # redis.get "key"                         # => "new-value"
    # ```
    #
    # NOTE: `nx` and `xx` are mutually exclusive, as are `ex` and `px`. They exist in the same method signature only to avoid an explosion of `set` implementations.
    def set(
      key : String,
      value : String | Bytes,
      *,
      ex : (String | Int)? = nil,
      px : String | Int | Nil = nil,
      nx = false,
      xx = false,
      keepttl = false,
      get = false,
    )
      command = {"set", key, value}
      command += {"nx"} if nx
      command += {"xx"} if xx
      command += {"get"} if get
      command += {"ex", ex.to_s} if ex
      command += {"px", px.to_s} if px
      command += {"keepttl"} if keepttl

      run command
    end

    # Get the value for the specified key
    #
    # ```
    # redis.set "foo", "bar"
    # redis.get("foo") # => "bar"
    # ```
    def get(key : String)
      run({"get", key})
    end

    # Delete `key` and return its value, similar to `Hash#delete` in Crystal.
    def getdel(key : String)
      run({"getdel", key})
    end

    # Atomically increment and return the integer value for the specified key,
    # creating it if it does not exist
    #
    # ```
    # redis.del "counter"
    # redis.incr "counter" # => 1
    # ```
    def incr(key : String)
      run({"incr", key})
    end

    # Atomically decrement and return the integer value for the specified key,
    # creating it if it does not exist
    #
    # ```
    # redis.del "counter"
    # redis.decr "counter" # => -1
    # ```
    def decr(key : String)
      run({"decr", key})
    end

    # Atomically increment and return the integer value for the specified key by
    # the specified amount, creating it if it does not exist
    #
    # ```
    # redis.del "counter"
    # redis.incrby "counter", 2 # => 2
    # ```
    def incrby(key : String, amount : Int | String)
      run({"incrby", key, amount.to_s})
    end

    # Atomically decrement and return the integer value for the specified key by
    # the specified amount, creating it if it does not exist
    #
    # ```
    # redis.del "counter"
    # redis.decrby "counter", 2 # => -2
    # ```
    def decrby(key : String, amount : Int | String)
      run({"decrby", key, amount.to_s})
    end

    # Atomically increment and return the floating-point value for `key`
    # by `amount`, creating it as if it were `0` if it does not exist.
    #
    # ```
    # redis.del "metric"
    # redis.incrbyfloat "metric", 4.2 # => "4.2"
    # redis.incrbyfloat "metric", 6.9 # => "11.1"
    # ```
    #
    # NOTE: The RESP2 protocol used by Redis does not support encoding floating-
    # point numbers, so the server will return this value as a string.
    def incrbyfloat(key : String, amount : Float | String)
      run({"incrbyfloat", key, amount.to_s})
    end

    def increx(
      key : String,
      *,
      byint int_increment : Int | String | Nil = nil,
      byfloat float_increment : Float | String | Nil = nil,
      lbound : Int | Float | String | Nil = nil,
      ubound : Int | Float | String | Nil = nil,
      saturate : Bool = false,
      ex : Time::Span | String | Int | Nil = nil,
      px : Time::Span | String | Int | Nil = nil,
      exat : Time | String | Int | Nil = nil,
      pxat : Time | String | Int | Nil = nil,
      persist : Bool = false,
      enx : Bool = false,
    )
      # We *could* use the type system to guarantee these at compile-time, but
      # then there would be at least 15 overloads of this method and I'm not
      # sure that's worth it.
      if {ex, px, exat, pxat, persist}.count(&.itself) > 1
        raise ArgumentError.new("ex, px, exat, pxat, and persist are mutually exclusive")
      end
      if int_increment && float_increment
        raise ArgumentError.new("byint and byfloat are mutually exclusive")
      end

      if ex.is_a? Time::Span
        ex = ex.total_seconds.round.to_i64
      elsif px.is_a? Time::Span
        px = px.total_milliseconds.round.to_i64
      elsif exat.is_a? Time
        exat = exat.to_unix
      elsif pxat.is_a? Time
        pxat = pxat.to_unix_ms
      end

      command = {"increx", key}
      command += {"byint", int_increment.to_s} if int_increment
      command += {"byfloat", float_increment.to_s} if float_increment
      command += {"lbound", lbound.to_s} if lbound
      command += {"ubound", ubound.to_s} if ubound
      command += {"saturate"} if saturate
      command += {"ex", ex.to_s} if ex
      command += {"px", px.to_s} if px
      command += {"exat", exat.to_s} if exat
      command += {"pxat", pxat.to_s} if pxat
      command += {"persist"} if persist
      command += {"enx"} if enx

      run command
    end

    # Return the number of bytes in the string stored in `key`, returns `0` if
    # the key does not exist.
    #
    # ```
    # redis.set "foo", "bar"
    # redis.strlen("foo")        # => 3
    # redis.strlen(UUID.v4.to_s) # => 0
    # ```
    def strlen(key : String)
      run({"strlen", key})
    end

    # Delete all specified keys and return the number of keys deleted.
    #
    # ```
    # redis.set "foo", "12"
    # redis.del "foo", "bar" # => 1
    # redis.del "foo", "bar" # => 0
    # ```
    def del(*keys : String)
      run({"del"} + keys)
    end

    # Delete all specified keys and return the number of keys deleted.
    #
    # ```
    # redis.set "foo", "12"
    # redis.del ["foo", "bar"] # => 1
    # redis.del ["foo", "bar"] # => 0
    # ```
    def del(keys : Enumerable(String))
      size = keys.size
      return 0_i64 if size == 0

      command = Array(String).new(initial_capacity: 1 + size)
      command << "del"
      command.concat keys

      run command
    end

    def unlink(*keys : String)
      run({"unlink"} + keys)
    end

    def unlink(keys : Enumerable(String))
      command = Array(String).new(initial_capacity: 1 + keys.size)
      command << "unlink"
      command.concat keys

      run command
    end

    # Return the number of specified keys that exist
    #
    # ```
    # redis.exists("foo", "bar") # => 0
    # redis.set "foo", "exists now"
    # redis.exists("foo", "bar") # => 1
    # redis.set "bar", "also exists now"
    # redis.exists("foo", "bar") # => 2
    # ```
    def exists(*keys : String)
      run({"exists"} + keys)
    end

    # Return the number of specified keys that exist
    #
    # ```
    # redis.exists(%w[foo bar]) # => 0
    # redis.set "foo", "exists now"
    # redis.exists(%w[foo bar]) # => 1
    # redis.set "bar", "also exists now"
    # redis.exists(%w[foo bar]) # => 2
    # ```
    def exists(keys : Enumerable(String))
      command = Array(String).new(initial_capacity: 1 + keys.size)
      command << "exists"
      command.concat keys

      run command
    end

    # Rename the key stored in `source` to `target`.
    def rename(source : String, target : String)
      run({"rename", source, target})
    end

    # Rename the key stored in `source` to `target` if and only if:
    # - `source` exists
    # - `target` does not exist
    #
    # Returns `1` if the rename was successful, `0` if `target` already exists.
    # Raises an error if `source` does not exist.
    def renamenx(source : String, target : String)
      run({"renamenx", source, target})
    end

    def scan(cursor : String = "0", match : String? = nil, count : String | Int | Nil = nil, type : String? = nil)
      # SCAN cursor [MATCH pattern] [COUNT count] [TYPE type]
      command = {"scan", cursor}
      command += {"match", match} if match
      command += {"count", count.to_s} if count
      command += {"type", type} if type

      run command
    end

    def publish(channel : String, message : String)
      run({"publish", channel, message})
    end

    # Publish a message to a sharded pubsub channel. In a Redis cluster, the
    # message is delivered only to subscribers on the shard that owns the
    # channel's hash slot.
    #
    # Requires Redis 7.0 or later.
    def spublish(channel : String, message : String)
      run({"spublish", channel, message})
    end

    # Preload a Lua script, returning the SHA of the script to pass to `evalsha`.
    # ```
    # sha = redis.script_load(<<-LUA)
    #   return "Hello " + ARGV[1]
    # LUA
    #
    # redis.evalsha(sha, args: ["world"]) # => "Hello world"
    # ```
    def script_load(script : String)
      run({"script", "load", script})
    end

    # Flush the Lua scripts cache, see [the official docs](https://redis.io/commands/script-flush/).
    #
    # ```
    # redis.script_flush :async # Flush scripts asynchronously
    # redis.script_flush :sync  # Flush scripts immediately
    # ```
    def script_flush(mode : ScriptFlushMode)
      run({"script", "flush", mode.to_s})
    end

    enum ScriptFlushMode
      ASYNC
      SYNC
    end

    # Flush the Lua scripts cache, see [the official docs](https://redis.io/commands/script-flush/).
    #
    # ```
    # redis.script_flush
    # ```
    def script_flush
      run({"script", "flush"})
    end

    # Return an array where each entry is `1` if the corresponding entry in the
    # list of `shas` exists or `0` if it does not.
    def script_exists(*shas : String)
      script_exists shas
    end

    # :ditto:
    def script_exists(shas : Enumerable(String))
      command = Array(String).new(initial_capacity: 2 + shas.size)
      command << "script" << "exists"
      shas.each { |sha| command << sha }

      run command
    end

    # Kill the currently executing `eval` script, assuming no write operation
    # was yet performed by the script.
    def script_kill
      run({"script", "kill"})
    end

    # Shorthand for defining all of the EVAL* commands since they're all pretty
    # much identical.
    private macro define_eval(command, arg_name)
      # Evaluate the given Lua script, either referenced by SHA with `evalsha`
      # or directly with `eval`.
      #
      # NOTE: Use `eval` only for very trivial scripts and `evalsha` for larger
      # or frequently executed scripts to amortize parse/compile time as well as
      # send fewer bytes along the wire.
      #
      # NOTE: Use `eval_ro` and `evalsha_ro` in a clustered environment to
      # evaluate the scripts on read-only replicas.
      #
      # ```
      # script = <<-LUA
      #   return "this script was " + ARGV[1]
      # LUA
      #
      # sha = redis.script_load(script)
      # redis.eval(script, args: ["evaluated on the fly"]
      # redis.evalsha(sha, args: ["precompiled"])
      # ```
      def {{command.id}}({{arg_name.id}} : String, keys : Enumerable(String) = EmptyEnumerable.new, args : Enumerable(String) = EmptyEnumerable.new)
        command = Array(String).new(initial_capacity: 3 + keys.size + args.size)
        command << "{{command.id}}" << {{arg_name.id}} << keys.size.to_s
        keys.each { |key| command << key }
        args.each { |arg| command << arg }

        run command
      end
    end

    define_eval evalsha, sha
    define_eval evalsha_ro, sha
    define_eval eval, script
    define_eval eval_ro, script

    # This type exists to avoid allocation of an array on the heap.
    struct EmptyEnumerable
      include Enumerable(String)

      def each(&block : String ->)
      end

      def size
        0
      end
    end

    def function_load(code : String, replace : Bool = true)
      command = {"function", "load"}
      command += {"replace"} if replace
      command += {code.lstrip}

      run command
    end

    def function_delete(library : String)
      run({"function", "delete", library})
    end

    def function_list(library_pattern : String? = nil, *, withcode : Bool = false)
      command = {"function", "list"}
      command += {"libraryname", library_pattern} if library_pattern
      command += {"withcode"} if withcode

      run command
    end

    def fcall(
      function : String,
      keys : Enumerable(String),
      args : Enumerable(String),
    )
      command = Array(String).new(3 + args.size + keys.size)
      command << "fcall" << function
      command << keys.size.to_s
      command.concat keys
      command.concat args

      run command
    end

    def fcall_ro(
      function : String,
      keys : Enumerable(String),
      args : Enumerable(String),
    )
      command = Array(String).new(3 + args.size + keys.size)
      command << "fcall_ro" << function
      command << keys.size.to_s
      command.concat keys
      command.concat args

      run command
    end

    def expire(key : String, ttl : Time::Span)
      expire key, ttl.total_seconds.to_i64
    end

    def expire(key : String, ttl : Int)
      run({"expire", key, ttl.to_s})
    end

    def pexpire(key : String, ttl : Time::Span)
      pexpire key, ttl.total_milliseconds.to_i64
    end

    def pexpire(key : String, ttl : Int)
      run({"pexpire", key, ttl.to_s})
    end

    def expireat(key : String, at : Time)
      run({"expireat", key, at.to_unix.to_s})
    end

    def pexpireat(key : String, at : Time)
      run({"pexpireat", key, at.to_unix_ms.to_s})
    end

    def ttl(key : String)
      run({"ttl", key})
    end

    def pttl(key : String)
      run({"pttl", key})
    end

    def type(key : String)
      run({"type", key})
    end

    def mget(*keys : String)
      run({"mget"} + keys)
    end

    def mget(keys : Enumerable(String))
      return [] of Redis::Value if keys.empty?

      command = Array(String).new(initial_capacity: 1 + keys.size)
      command << "mget"
      keys.each { |key| command << key }

      run command
    end

    def mset(**data : String)
      mset data
    end

    def mset(data : ::Hash(String, String) | NamedTuple)
      command = Array(String).new(initial_capacity: 1 + data.size * 2)
      command << "mset"
      data.each do |key, value|
        command << key.to_s << value
      end

      run command
    end

    def mset(data : Enumerable(String))
      unless data.size.even?
        raise ArgumentError.new("The MSET command requires an even number of arguments")
      end

      command = Array(String).new(initial_capacity: 1 + data.size)
      command << "mset"
      command.concat data

      run command
    end

    def mset(*data : String)
      unless data.size.even?
        raise ArgumentError.new("The MSET command requires an even number of arguments")
      end

      run({"mset"} + data)
    end

    def msetex(
      data : NamedTuple | ::Hash(String, String),
      *,
      nx : Bool = false,
      xx : Bool = false,
      ex : Time::Span | String | Int | Nil = nil,
      px : Time::Span | String | Int | Nil = nil,
      keepttl : Bool = false,
    )
      command = Array(String).new(initial_capacity: 5 + data.size * 2)
      command << "msetex" << data.size.to_s
      data.each do |key, value|
        command << key.to_s << value
      end
      command << "nx" if nx
      command << "xx" if xx
      case ex
      in Nil
      in Time::Span
        command << "px" << ex.total_milliseconds.to_i.to_s
      in String, Int
        command << "ex" << ex.to_s
      end
      case px
      in Nil
      in Time::Span
        command << "px" << px.total_milliseconds.to_i.to_s
      in String, Int
        command << "px" << px.to_s
      end
      command << "keepttl" if keepttl

      run command
    end

    def append(key : String, value : String)
      run({"append", key, value})
    end

    # Send a `PING` command to the server, returning `message` if it is provided
    # or `"PONG"` otherwise.
    def ping(message : String? = nil)
      command = {"ping"}
      command += {message} if message
      run command
    end

    # Send a `DBSIZE` command to the server, returning the number of keys in the
    # currently-selected database.
    def dbsize
      command = {"dbsize"}
      run command
    end

    # Delete all the keys of the currently selected DB
    def flushdb
      run({"flushdb"})
    end

    # Delete all the keys of all the existing databases,
    # not just the currently selected one.
    def flushall
      run({"flushall"})
    end

    def info(section : String)
      run({"info", section})
    end

    def dump(key : String)
      run({"dump", key})
    end

    def wait(numreplicas replica_count : Int | String, timeout : Time::Span)
      wait replica_count, timeout.total_milliseconds.ceil.to_i
    end

    def wait(numreplicas replica_count : Int | String, timeout : Int | String)
      run({"wait", replica_count.to_s, timeout.to_s})
    end

    private def instant_time
      {% if compare_versions(Crystal::VERSION, "1.19.0") >= 0 %}
        Time.instant
      {% else %}
        Time.monotonic
      {% end %}
    end
  end
end
