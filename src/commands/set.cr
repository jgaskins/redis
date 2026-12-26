module Redis::Commands::Set
  # Add one or more `values` to the set stored at `key`, returning the number of
  # values that were added. Values already in the set are not counted.
  #
  # ```
  # redis.sadd "colors", "red", "green"  # => 2
  # redis.sadd "colors", "green", "blue" # => 1
  # ```
  def sadd(key : String, *values : String)
    run({"sadd", key} + values)
  end

  # Add one or more `values` to the set stored at `key`, returning the number of
  # values that were added. Values already in the set are not counted.
  #
  # ```
  # redis.sadd "colors", %w[red green]  # => 2
  # redis.sadd "colors", %w[green blue] # => 1
  # ```
  def sadd(key : String, values : Enumerable(String))
    command = Array(String).new(initial_capacity: 2 + values.size)
    command << "sadd" << key
    command.concat values

    run command
  end

  # Add one or more `members` to the set stored at `key` and optionally sets an
  # expiration timestamp or TTL, returning `1` if any set members were added or
  # updated, `0` if none were (for example, if `mnx` or `mxx` is set or if the
  # TTLs are the same). Redis does not count members that were neither added nor
  # updated.
  #
  # Conditional
  # - `mnx: true` adds or updates the set only if none of them exist in the set
  # - `mxx: true` adds or updates the set only if all of them already exist in
  #   the set
  # - `mnx` and `mxx` are mutually exclusive. Setting both results in an error.
  #
  # Expiration/TTL
  # - `ex` sets the TTL in seconds (milliseconds if a `Time::Span` is provided)
  #   of each new or updated member provided
  # - `px` sets the TTL in milliseconds of each new or updated member provided
  # - `exat`, if provided, is the Unix timestamp with 1-second precision
  #   (millisecond precision if a `Time` is provided) for the expiration of each
  #   set member provided. `exat: 1.minute.from_now` is equivalent to
  #   `ex: 1.minute`.
  # - `pxat`, if provided, is the Unix timestamp with millisecond precision for
  #   the expiration of each set member provided. `pxat: 1.minute.from_now` is
  #   equivalent to `pxat: 1.minute`.
  # - `keepttl: true` avoids changing or removing the existing TTL on each set
  #   member provided
  # - All of these expiration/TTL-related arguments are mutually exclusive.
  #   Setting more than one results in an error from the Redis server.
  #
  # ```
  # # See who all is currently set as online, using TTLs as keepalives for those
  # # users. As long as the user interacts with the app once per 5 minutes, they
  # # will be shown as online.
  #
  # key = "users-online"
  # expiration = 5.minutes.from_now
  #
  # redis.saddex key, user_id, exat: expiration # => 1
  # redis.saddex key, user_id, exat: expiration # => 0
  # ```
  def saddex(
    key : String,
    *members : String,
    mnx : Bool = false,
    mxx : Bool = false,
    ex : Time::Span | String | Int | Nil = nil,
    px : Time::Span | String | Int | Nil = nil,
    exat : Time | String | Int | Nil = nil,
    pxat : Time | String | Int | Nil = nil,
    keepttl : Bool = false,
  )
    command = {"saddex", key}
    case ex
    in Time::Span
      command += {"px", ex.total_milliseconds.round.to_i64}
    in String
      command += {"ex", ex}
    in Int
      command += {"ex", ex.to_i64}
    in Nil
      # Do nothing
    end
    case px
    in Time::Span
      command += {"px", px.total_milliseconds.round.to_i64}
    in String
      command += {"px", px}
    in Int
      command += {"px", px.to_i64}
    in Nil
      # Do nothing
    end
    case exat
    in Time
      command += {"pxat", exat.to_unix_ms.round.to_i64}
    in String
      command += {"exat", exat}
    in Int
      command += {"exat", exat.to_i64}
    in Nil
      # Do nothing
    end
    case pxat
    in Time
      command += {"pxat", pxat.to_unix_ms.round.to_i64}
    in String
      command += {"pxat", pxat}
    in Int
      command += {"pxat", pxat.to_i64}
    in Nil
      # Do nothing
    end
    command += {"keepttl"} if keepttl
    command += {"members", members.size} + members

    run command
  end

  # Add one or more `members` to the set stored at `key` and optionally sets an
  # expiration timestamp or TTL, returning `1` if any set members were added or
  # updated, `0` if none were (for example, if `mnx` or `mxx` is set or if the
  # TTLs are the same). Redis does not count members that were neither added nor
  # updated.
  #
  # Conditional
  # - `mnx: true` adds or updates the set only if none of them exist in the set
  # - `mxx: true` adds or updates the set only if all of them already exist in
  #   the set
  # - `mnx` and `mxx` are mutually exclusive. Setting both results in an error.
  #
  # Expiration/TTL
  # - `ex` sets the TTL in seconds (milliseconds if a `Time::Span` is provided)
  #   of each new or updated member provided
  # - `px` sets the TTL in milliseconds of each new or updated member provided
  # - `exat`, if provided, is the Unix timestamp with 1-second precision
  #   (millisecond precision if a `Time` is provided) for the expiration of each
  #   set member provided. `exat: 1.minute.from_now` is equivalent to
  #   `ex: 1.minute`.
  # - `pxat`, if provided, is the Unix timestamp with millisecond precision for
  #   the expiration of each set member provided. `pxat: 1.minute.from_now` is
  #   equivalent to `pxat: 1.minute`.
  # - `keepttl: true` avoids changing or removing the existing TTL on each set
  #   member provided
  # - All of these expiration/TTL-related arguments are mutually exclusive.
  #   Setting more than one results in an error from the Redis server.
  #
  # ```
  # # See who all is currently set as online, using TTLs as keepalives for those
  # # users. As long as the user interacts with the app once per 5 minutes, they
  # # will be shown as online.
  #
  # key = "users-online"
  # expiration = 5.minutes.from_now
  #
  # redis.saddex key, user_id, exat: expiration # => 1
  # redis.saddex key, user_id, exat: expiration # => 0
  # ```
  def saddex(
    key : String,
    *,
    mnx : Bool = false,
    mxx : Bool = false,
    ex : Time::Span | String | Int | Nil = nil,
    px : Time::Span | String | Int | Nil = nil,
    exat : Time | String | Int | Nil = nil,
    pxat : Time | String | Int | Nil = nil,
    keepttl : Bool = false,
    members : Enumerable(String),
  )
    command = Array(String | Int64).new(initial_capacity: 8 + members.size)
    command << "saddex" << key
    command << "mnx" if mnx
    command << "mxx" if mxx
    case ex
    in Time::Span
      command << "px" << ex.total_milliseconds.round.to_i64
    in String
      command << "ex" << ex
    in Int
      command << "ex" << ex.to_i64
    in Nil
      # Do nothing
    end
    case px
    in Time::Span
      command << "px" << px.total_milliseconds.round.to_i64
    in String
      command << "px" << px
    in Int
      command << "px" << px.to_i64
    in Nil
      # Do nothing
    end
    case exat
    in Time
      command << "pxat" << exat.to_unix_ms.round.to_i64
    in String
      command << "exat" << exat
    in Int
      command << "exat" << exat.to_i64
    in Nil
      # Do nothing
    end
    case pxat
    in Time
      command << "pxat" << pxat.to_unix_ms.round.to_i64
    in String
      command << "pxat" << pxat
    in Int
      command << "pxat" << pxat.to_i64
    in Nil
      # Do nothing
    end
    command << "keepttl" if keepttl
    command << "members" << members.size
    command.concat members

    run command
  end

  # Set the TTL in seconds on one or more `members` of the set stored at `key`,
  # optionally adding a condition on setting each one.
  #
  # - `nx: true` sets the TTL only if the member doesn't have one
  # - `xx: true` sets the TTL only if the member *does* have one
  # - `gt: true` sets the TTL only if it's greater than the current one (if it
  #   doesn't have one, it's treated as an infinite TTL and doesn't set it)
  # - `lt: true` sets the TTL only if it's less than the current one (if it
  #   doesn't have one, it's treated as an infinite TTL and always sets it)
  #
  # Returns an array containing a `Commands#expire` result for each member:
  #
  # - `-2` if the key does not contain that member
  # - `0` if the `nx`, `xx`, `gt`, or `lt` condition prevented setting the TTL
  # - `1` if the TTL was set or updated
  # - `2` if the member was removed as a result of setting this TTL to 0
  #
  # ```
  # redis.sexpire "users-online", 5.minutes,
  #   members: user_ids,
  #   gt: true
  # ```
  def sexpire(
    key : String,
    ttl : Time::Span | String | Int,
    members : Enumerable(String),
    *,
    nx = false,
    xx = false,
    gt = false,
    lt = false,
  )
    command = Array(String | Int64).new(6 + members.size)
    command << "sexpire" << key
    case ttl
    in Time::Span
      command << ttl.total_seconds.round.to_i64
    in String
      command << ttl
    in Int
      command << ttl.to_i64
    end
    command << "nx" if nx
    command << "xx" if xx
    command << "gt" if gt
    command << "lt" if lt
    command << "members" << members.size
    command.concat members

    run command
  end

  # Set the TTL in milliseconds on one or more `members` of the set stored at
  # `key`, optionally adding a condition on setting each one.
  #
  # - `nx: true` sets the TTL only if the member doesn't have one
  # - `xx: true` sets the TTL only if the member *does* have one
  # - `gt: true` sets the TTL only if it's greater than the current one (if it
  #   doesn't have one, it's treated as an infinite TTL and doesn't set it)
  # - `lt: true` sets the TTL only if it's less than the current one (if it
  #   doesn't have one, it's treated as an infinite TTL and always sets it)
  #
  # Returns an array containing a `Commands#expire` result for each member:
  #
  # - `-2` if the key does not contain that member
  # - `0` if the `nx`, `xx`, `gt`, or `lt` condition prevented setting the TTL
  # - `1` if the TTL was set or updated
  # - `2` if the member was removed as a result of setting this TTL to 0
  #
  # ```
  # redis.spexpire "users-online", 5.minutes,
  #   members: user_ids,
  #   gt: true
  # ```
  def spexpire(
    key : String,
    ttl : Time::Span | String | Int,
    members : Enumerable(String),
    *,
    nx = false,
    xx = false,
    gt = false,
    lt = false,
  )
    command = Array(String | Int64).new(6 + members.size)
    command << "spexpire" << key
    case ttl
    in Time::Span
      command << ttl.total_milliseconds.round.to_i64
    in String
      command << ttl
    in Int
      command << ttl
    end
    command << "nx" if nx
    command << "xx" if xx
    command << "gt" if gt
    command << "lt" if lt
    command << "members" << members.size.to_i64
    command.concat members

    run command
  end

  # Return the TTLs in seconds of all the given `members`
  def sttl(key : String, *members : String)
    run({"sttl", key, "members", members.size} + members)
  end

  # Return the TTLs in seconds of all the given `members`
  def sttl(key : String, members : Enumerable(String))
    command = Array(String | Int64).new(4 + members.size)
    command << "sttl" << key << "members" << members.size.to_i64
    command.concat members

    run command
  end

  # Return the TTLs in milliseconds of all the given `members`
  def spttl(key : String, *members : String)
    run({"spttl", key, "members", members.size.to_i64} + members)
  end

  # Return the TTLs in milliseconds of all the given `members`
  def spttl(key : String, members : Enumerable(String))
    command = Array(String | Int64).new(4 + members.size)
    command << "spttl" << key << "members" << members.size.to_i64
    command.concat members

    run command
  end

  # Remove the TTLs of all the given `members` of the set stored in `key`
  def spersist(key : String, members : Enumerable(String))
    command = Array(String | Int64).new(4 + members.size)
    command << "spersist" << key << "members" << members.size.to_i64
    command.concat members

    run command
  end

  # Removes and returns a member of the set, or many members in an array if
  # `count` is provided.
  #
  # ```
  # redis.sadd key, %w[a b c]
  # result = redis.spop(key)    # => "b"
  # result = redis.spop(key, 2) # => ["c", "a"]
  # ```
  def spop(key : String, count : Int? = nil)
    command = {"spop", key}
    command += {count} if count

    run command
  end

  # Returns a random member of the set, or many members in an array if `count`
  # is provided.
  #
  # ```
  # redis.sadd key, %w[a b c]
  # result = redis.srandmember(key)    # => "b"
  # result = redis.srandmember(key, 3) # => ["c", "a", "b"]
  # ```
  def srandmember(key : String, count : Int? = nil)
    command = {"srandmember", key}
    command += {count} if count

    run command
  end

  # Return `1` if `value` is a member of the set stored at `key`, or `0` if it
  # is not or `key` does not exist.
  #
  # ```
  # redis.sadd "colors", "red"
  # redis.sismember "colors", "red"  # => 1
  # redis.sismember "colors", "blue" # => 0
  # ```
  def sismember(key : String, value : String)
    run({"sismember", key, value})
  end

  # Return an array of `sismember` results, one for each of `members`.
  #
  # ```
  # redis.sadd "colors", %w[red blue]
  # redis.smismember("colors", "red", "green") # => [1, 0]
  # ```
  def smismember(key, *members : String)
    run({"smismember", key} + members)
  end

  # Return an array of `sismember` results, one for each of `members`.
  #
  # ```
  # redis.sadd "colors", %w[red blue]
  # redis.smismember("colors", "red", "green") # => [1, 0]
  # ```
  def smismember(key, members : Enumerable(String))
    command = Array(String).new(2 + members.size)
    command << "smismember" << key
    command.concat members

    run command
  end

  # Return all of the members of the set stored at `key` as an `Array`, in no
  # particular order. If `key` does not exist, the `Array` is empty.
  #
  # NOTE: This returns the entire set at once. For large sets, consider using
  # `Redis::Client#sscan_each` to avoid blocking the Redis server.
  #
  # ```
  # redis.sadd "colors", "red", "green"
  # redis.smembers "colors" # => ["red", "green"]
  # ```
  def smembers(key : String)
    run({"smembers", key})
  end

  # Remove one or more `values` from the set stored at `key`, returning the
  # number of values that were removed.
  #
  # ```
  # redis.sadd "colors", "red", "green"
  # redis.srem "colors", "red", "blue" # => 1
  # ```
  def srem(key : String, *values : String)
    run({"srem", key} + values)
  end

  # Remove one or more `members` from the set stored at `key`, returning the
  # number of members that were removed.
  #
  # ```
  # redis.sadd "colors", "red", "green"
  # redis.srem "colors", %w[red blue] # => 1
  # ```
  def srem(key : String, members : Enumerable(String))
    command = Array(String).new(initial_capacity: 2 + members.size)
    command << "srem" << key
    command.concat members

    run command
  end

  # Return the members of the set stored at `first` that are not in any of the
  # sets stored at `others`, as an `Array` in no particular order.
  #
  # ```
  # redis.sadd "primary", "red", "green", "blue"
  # redis.sadd "warm", "red", "orange"
  # redis.sdiff "primary", "warm" # => ["green", "blue"]
  # ```
  def sdiff(first : String, *others : String)
    run({"sdiff", first} + others)
  end

  # Store the members of the first set in `others` that are not in any of the
  # remaining sets in `others` at `destination`, returning the number of members
  # in the resulting set. If `destination` already exists, it is overwritten.
  #
  # ```
  # redis.sadd "primary", "red", "green", "blue"
  # redis.sadd "warm", "red", "orange"
  # redis.sdiffstore "cool", "primary", "warm" # => 2
  # ```
  def sdiffstore(destination : String, *others : String)
    run({"sdiffstore", destination} + others)
  end

  # Store the members of the first set in `others` that are not in any of the
  # remaining sets in `others` at `destination`, returning the number of members
  # in the resulting set. If `destination` already exists, it is overwritten.
  #
  # ```
  # redis.sadd "primary", "red", "green", "blue"
  # redis.sadd "warm", "red", "orange"
  # redis.sdiffstore "cool", %w[primary warm] # => 2
  # ```
  def sdiffstore(destination : String, others : Enumerable(String))
    command = Array(String).new(2 + others.size)
    command << "sdiffstore" << destination
    command.concat others

    run command
  end

  # Return the number of members of the set stored in `key` that are not in the
  # sets stored in the keys referenced in `others`, optionally stopping counting
  # at `limit`.
  #
  # ```
  # redis.sadd "members", %w[a b c d e]
  # redis.sadd "banned-members", %w[a b]
  # redis.sadd "blocked-members" %w[c]
  # redis.sdiffcard("members", %w[banned-members blocked-members]) # => 2
  # ```
  def sdiffcard(key : String, others : Enumerable(String), *, limit : Int? = nil)
    command = Array(String | Int64).new(4 + others.size)
    command << "sdiffcard" << others.size + 1 << key
    command.concat others
    command << "limit" << limit.to_i64 if limit

    run command
  end

  # Return the members that are in all of the sets stored at `first` and
  # `others`, as an `Array` in no particular order.
  #
  # ```
  # redis.sadd "primary", "red", "green", "blue"
  # redis.sadd "warm", "red", "orange"
  # redis.sinter "primary", "warm" # => ["red"]
  # ```
  def sinter(first : String, *others : String)
    run({"sinter", first} + others)
  end

  # Return the members that are in all of the sets stored at `keys`, as an
  # `Array` in no particular order.
  #
  # ```
  # redis.sadd "primary", "red", "green", "blue"
  # redis.sadd "warm", "red", "orange"
  # redis.sinter %w[primary warm] # => ["red"]
  # ```
  def sinter(keys : Enumerable(String))
    command = Array(String).new(initial_capacity: 1 + keys.size)
    command << "sinter"
    command.concat keys

    run command
  end

  # Store the members that are in all of the sets stored at `others` in
  # `destination`, returning the number of members in the resulting set. If
  # `destination` already exists, it is overwritten.
  #
  # ```
  # redis.sadd "primary", "red", "green", "blue"
  # redis.sadd "warm", "red", "orange"
  # redis.sinterstore "both", "primary", "warm" # => 1
  # ```
  def sinterstore(destination : String, *others : String)
    run({"sinterstore", destination} + others)
  end

  # Store the members that are in all of the sets stored at `others` in
  # `destination`, returning the number of members in the resulting set. If
  # `destination` already exists, it is overwritten.
  #
  # ```
  # redis.sadd "primary", "red", "green", "blue"
  # redis.sadd "warm", "red", "orange"
  # redis.sinterstore "both", %w[primary warm] # => 1
  # ```
  def sinterstore(destination : String, others : Enumerable(String))
    command = Array(String).new(initial_capacity: 2 + others.size)
    command << "sinterstore" << destination
    command.concat others

    run command
  end

  # Return the number of values that are in all sets stored in `keys`,
  # optionally stopping counting at `limit`.
  #
  # ```
  # redis.sadd "one", %w[a b c]
  # redis.sadd "two", %w[b c d]
  # redis.sintercard(%w[one two]) # => 2
  # ```
  def sintercard(keys : Enumerable(String), *, limit : Int? = nil)
    command = Array(String | Int64).new(initial_capacity: 3 + keys.size)
    command << "sintercard" << keys.size.to_i64
    command.concat keys
    command << "limit" << limit.to_i64 if limit

    run command
  end

  # Return the members that are in any of the sets stored at `keys` as an
  # `Array`, in no particular order.
  #
  # ```
  # redis.sadd "primary", "red", "green", "blue"
  # redis.sadd "warm", "red", "orange"
  # redis.sunion "primary", "warm" # => ["red", "green", "blue", "orange"]
  # ```
  def sunion(*keys : String)
    run({"sunion"} + keys)
  end

  # Return the members that are in any of the sets stored at `keys` as an
  # `Array`, in no particular order.
  #
  # ```
  # redis.sadd "primary", "red", "green", "blue"
  # redis.sadd "warm", "red", "orange"
  # redis.sunion %w[primary warm] # => ["red", "green", "blue", "orange"]
  # ```
  def sunion(keys : Enumerable(String))
    command = Array(String).new(1 + keys.size)
    command << "sunion"
    command.concat keys

    run command
  end

  # Store the members that are in any of the sets stored at `others` in
  # `destination`, returning the number of members in the resulting set. If
  # `destination` already exists, it is overwritten.
  #
  # ```
  # redis.sadd "primary", "red", "green", "blue"
  # redis.sadd "warm", "red", "orange"
  # redis.sunionstore "all", "primary", "warm" # => 4
  # ```
  def sunionstore(destination : String, *others : String)
    run({"sunionstore", destination} + others)
  end

  # Store the members that are in any of the sets stored at `others` in
  # `destination`, returning the number of members in the resulting set. If
  # `destination` already exists, it is overwritten.
  #
  # ```
  # redis.sadd "primary", "red", "green", "blue"
  # redis.sadd "warm", "red", "orange"
  # redis.sunionstore "all", %w[primary warm] # => 4
  # ```
  def sunionstore(destination : String, others : Enumerable(String))
    command = Array(String).new(2 + others.size)
    command << "sunionstore" << destination
    command.concat others

    run command
  end

  # Return the number of unique members that exist in _any_ of the sets stored
  # in `keys`, optionally approximating or limiting the count.
  #
  # ```
  # redis.sadd "songs:aerosmith", ["Come Together", "Love in an Elevator"]
  # redis.sadd "songs:beatles", ["Come Together", "Lucy in the Sky with Diamonds"]
  # redis.sunioncard(%w[songs:aerosmith songs:beatles]) # => 3
  # ```
  def sunioncard(keys : Enumerable(String), *, approx : Bool = false, limit : Int? = nil)
    command = Array(String | Int64).new(5 + keys.size)
    command << "sunioncard" << keys.size
    command.concat keys
    command << "approx" if approx
    command << "limit" << limit.to_i64 if limit

    run command
  end

  # Return the number of members in the set stored at `key`, or `0` if `key` does
  # not exist.
  #
  # ```
  # redis.sadd "colors", "red", "green"
  # redis.scard "colors" # => 2
  # ```
  def scard(key : String)
    run({"scard", key})
  end

  # Atomically move `member` from the set stored at `source` to the set stored at
  # `destination`. Returns `1` if `member` was moved, or `0` if it was not in
  # `source`.
  #
  # ```
  # redis.sadd "todo", "laundry"
  # redis.smove "todo", "done", "laundry" # => 1
  # redis.smove "todo", "done", "laundry" # => 0
  # ```
  def smove(source : String, destination : String, member : String)
    run({"smove", source, destination, member})
  end

  # Execute the `SSCAN` command to return a subset of members in the set stored
  # at `key`, allowing you to iterate through the members of the set without
  # blocking the Redis server for too long at a time. Pass `match` to return only
  # members matching a glob-style pattern and `count` to hint at how many members
  # to return per call.
  #
  # NOTE: You probably want to use `Redis::Client#sscan_each` instead of using
  # this method directly.
  #
  # ```
  # cursor = "0"
  # loop do
  #   response = redis.sscan(key, cursor)
  #   cursor, members = response.as(Array)
  #   cursor = cursor.as(String)
  #   members.as(Array).each do |member|
  #     # Do something with that set member...
  #   end
  #   break if cursor == "0"
  # end
  # ```
  def sscan(key : String, cursor : String, match pattern : String? = nil, count : String? = nil)
    command = {"sscan", key, cursor}
    command += {"match", pattern} if pattern
    command += {"count", count} if count

    run command
  end
end
