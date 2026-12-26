require "./spec_helper"

require "../src/redis"

redis = Redis::Client.new
define_test redis
test = TestRunner.new(redis)

describe Redis::Commands::Set do
  test "can add and remove members of a set" do
    redis.sadd(key, "a").should eq 1
    redis.sadd(key, "a").should eq 0
    redis.smembers(key).should eq %w[a]

    redis.sadd key, "b"
    redis.smembers(key).includes?("a").should eq true
    redis.smembers(key).includes?("b").should eq true

    redis.srem key, "a"
    redis.smembers(key).includes?("a").should eq false
    redis.smembers(key).includes?("b").should eq true

    redis.sadd key, %w[a b c]
    redis.srem(key, %w[a b nope]).should eq 2
    redis.srem(key, "c", "nope").should eq 1
  end

  if test.server_version >= Version["8.12.0"]
    describe "#saddex" do
      test "adds a member with an expiration" do
        redis.saddex(key, "a", ex: 1.hour).should eq 1
        sleep 1.millisecond
        redis.saddex(key, "a", ex: 1.hour).should eq 1
        sleep 1.millisecond
        redis.saddex(key, "a", keepttl: true).should eq 0
        redis.sttl(key, "a").should eq [3600]
      end

      test "adds members with a timestamp expiration" do
        redis.saddex(key, "a", exat: 1.hour.from_now).should eq 1
        sleep 1.millisecond
        redis.saddex(key, "a", exat: 1.hour.from_now).should eq 1
        sleep 1.millisecond
        redis.saddex(key, "a", keepttl: true).should eq 0
        redis.sttl(key, "a").should eq [3600]
      end

      # I don't know why an expiration isn't required by the Redis server tbh
      # because that just makes this feel more like `sadd`, but it's suported
      # so we'll add it.
      test "does not require changing the expiration" do
        redis.saddex(key, "a").should eq 1
        redis.saddex(key, "a").should eq 0
        redis.sttl(key, "a").should eq [-1]
      end

      test "adds multiple members with an expiration" do
        redis.saddex(key, ex: 1.hour, members: %w[a b c]).should eq 1
      end

      test "adds multiple members iff none of them already exist in the set" do
        redis.saddex(key, mnx: true, members: %w[a]).should eq 1
        redis.saddex(key, mnx: true, members: %w[a b c]).should eq 0
        redis.saddex(key, mnx: true, members: %w[b c]).should eq 1
      end

      test "adds multiple members iff all of them already exist in the set" do
        redis.saddex key, "a", ex: 1.hour
        # We've gotta keep trying to change the expiration because `SADDEX`
        # returns 1 only when the contents of the set change. If we end up
        # trying to set the TTL on each set member to what it already is, it
        # doesn't update anything and just returns 0.
        #
        # I'm writing this comment because I've lost so much time trying to
        # figure out why tf these tests were so damn flaky. Turns out it was
        # caused by sometimes sending multiple `saddex` commands with the same
        # TTLs on the same members within the same millisecond, so sometimes
        # nothing was being updated.
        redis.saddex(key, ex: 2.hours, mxx: true, members: %w[a]).should eq 1
        redis.saddex(key, ex: 3.hours, mxx: true, members: %w[a b c]).should eq 0
        redis.saddex(key, ex: 4.hours, mxx: true, members: %w[b c]).should eq 0
        redis.saddex(key, ex: 5.hours, members: %w[b c]).should eq 1
        redis.saddex(key, ex: 6.hours, mxx: true, members: %w[a b c]).should eq 1
      end
    end

    describe "#sexpire" do
      test "expires set members" do
        redis.sadd key, %w[a b c]

        redis.sexpire(key, 123, members: %w[a b]).should eq [1, 1]

        redis.sttl(key, %w[a b c]).should eq [123, 123, -1]
      end

      test "can expire set members only if they don't yet have expirations" do
        redis.sadd key, %w[a b c]
        redis.sexpire key, 1.hour, members: %w[a b]

        redis.sexpire(key, 1.hour, nx: true, members: %w[a b c]).should eq [0, 0, 1]

        redis.sttl(key, %w[a b c]).should eq [3600, 3600, 3600]
      end

      test "can expire set members only if they already have expirations" do
        redis.sadd key, %w[a b c]
        redis.sexpire key, 1.hour, members: %w[a b]

        redis.sexpire(key, 1.hour, xx: true, members: %w[a b c]).should eq [1, 1, 0]

        redis.sttl(key, %w[a b c]).should eq [3600, 3600, -1]
      end

      test "can expire set members only if the expiration is being extended" do
        redis.sadd key, %w[a b c]
        redis.sexpire key, 1.hour, members: %w[a]
        redis.sexpire key, 3.hours, members: %w[b]

        redis.sexpire(key, 2.hours, gt: true, members: %w[a b c]).should eq [1, 0, 0]

        redis.sttl(key, %w[a b c]).should eq [7200, 3600 * 3, -1]
      end

      test "can expire set members only if the expiration is being reduced" do
        redis.sadd key, %w[a b c]
        redis.sexpire key, 1.hour, members: %w[a]
        redis.sexpire key, 3.hours, members: %w[b]

        redis.sexpire(key, 2.hours, lt: true, members: %w[a b c]).should eq [0, 1, 1]

        redis.sttl(key, %w[a b c]).should eq [3600, 7200, 7200]
      end
    end

    describe "#spexpire" do
      test "expires set members" do
        redis.sadd key, %w[a b c]

        redis.spexpire(key, 123, members: %w[a b]).should eq [1, 1]

        redis.spttl(key, %w[a b c]).as(Array).should eq [
          close_to(123),
          close_to(123),
          -1,
        ]
      end

      test "can expire set members only if they don't yet have expirations" do
        redis.sadd key, %w[a b c]
        redis.spexpire key, 1.hour, members: %w[a b]

        redis.spexpire(key, 1.hour, nx: true, members: %w[a b c]).should eq [0, 0, 1]

        redis.spttl(key, %w[a b c]).should eq [
          close_to(3600_000),
          close_to(3600_000),
          close_to(3600_000),
        ]
      end

      test "can expire set members only if they already have expirations" do
        redis.sadd key, %w[a b c]
        redis.spexpire key, 1.hour, members: %w[a b]

        redis.spexpire(key, 1.hour, xx: true, members: %w[a b c]).should eq [1, 1, 0]

        redis.spttl(key, %w[a b c]).should eq [
          close_to(3600_000),
          close_to(3600_000),
          -1,
        ]
      end

      test "can expire set members only if the expiration is being extended" do
        redis.sadd key, %w[a b c]
        redis.spexpire key, 1.hour, members: %w[a]
        redis.spexpire key, 3.hours, members: %w[b]

        redis.spexpire(key, 2.hours, gt: true, members: %w[a b c]).should eq [1, 0, 0]

        redis.spttl(key, %w[a b c]).as(Array).should eq [
          close_to(7200_000),
          close_to(3600_000 * 3),
          -1,
        ]
      end

      test "can expire set members only if the expiration is being reduced" do
        redis.sadd key, %w[a b c]
        redis.spexpire key, 1.hour, members: %w[a]
        redis.spexpire key, 3.hours, members: %w[b]

        redis.spexpire(key, 2.hours, lt: true, members: %w[a b c]).should eq [0, 1, 1]

        redis.spttl(key, %w[a b c]).should eq [
          close_to(3600_000),
          close_to(7200_000),
          close_to(7200_000),
        ]
      end
    end

    describe "#spersist" do
      test "removes the expiration for all members of a set" do
        redis.saddex key, ex: 1.hour, members: %w[a b c]
        redis.sadd key, "d" # no expiration

        redis.spersist(key, %w[a b d e]).should eq [1, 1, -1, -2]

        redis.sttl(key, %w[a b c d]).should eq [
          -1,             # "a" is persisted
          -1,             # "b" is persisted
          close_to(3600), # "c" is not persisted
          -1,             # "d" never had an expiration
        ]
      end
    end
  end

  test "can check whether a set has a value" do
    redis.sismember(key, "a").should eq 0
    redis.sadd key, "a"
    redis.sismember(key, "a").should eq 1
  end

  if test.server_version >= Version["6.2.0"]
    test "can check whether a set has multiple values" do
      redis.smismember(key, "a", "b", "c").should eq [0, 0, 0]
      redis.smismember(key, %w[a b c]).should eq [0, 0, 0]
      redis.sadd key, %w[a b]
      redis.smismember(key, "a", "b", "c").should eq [1, 1, 0]
      redis.smismember(key, %w[a b c]).should eq [1, 1, 0]
    end
  end

  describe "#spop" do
    test "pops a member of the set" do
      redis.spop(key).should be_nil
      redis.sadd key, "a"
      redis.spop(key).should eq "a"
      redis.scard(key).should eq 0
    end

    test "pops many members out of the set" do
      redis.sadd key, %w[a b c]

      members = redis.spop(key, 3).not_nil!

      members.should contain "a"
      members.should contain "b"
      members.should contain "c"
    end
  end

  describe "#srandmember" do
    test "returns a random member of the set" do
      redis.srandmember(key).should be_nil

      redis.sadd key, "a"

      redis.srandmember(key).should eq "a"
    end

    test "returns many random members of the set" do
      redis.sadd key, %w[a b c]

      results = redis.srandmember(key, 3).not_nil!

      results.should contain "a"
      results.should contain "b"
      results.should contain "c"
    end
  end

  test "can find the difference in multiple sets" do
    first = key
    second = random_key

    redis.sadd first, %w[a b c]
    redis.sadd second, %w[b c d]

    # Just the elements of first that are not in second
    redis.sdiff(first, second).should eq %w[a]
  ensure
    redis.del second if second
  end

  test "can store the difference in multiple sets" do
    first = key
    second = random_key
    destination = random_key

    begin
      redis.sadd first, %w[a b c]
      redis.sadd second, %w[c d e]
      redis.sdiffstore(destination, first, second).should eq 2
      redis.sdiffstore(destination, [first, second]).should eq 2
    ensure
      redis.del first, second, destination
    end
  end

  if test.server_version >= Version["8.10.0"]
    it "can return the cardinality of the difference of multiple sets" do
      main = random_key
      first = random_key
      second = random_key

      begin
        redis.sadd main, %w[a b c d e]
        redis.sadd first, %w[a]
        redis.sadd second, %w[e]
        redis.sdiffcard(main, [first, second]).should eq 3
        redis.sdiffcard(main, [first, second], limit: 2).should eq 2
      ensure
        redis.unlink first, second, main
      end
    end
  end

  test "can find the intersection of multiple sets" do
    first = key
    second = random_key
    third = random_key

    redis.sadd first, %w[a b c]
    redis.sadd second, %w[b c d]
    redis.sadd third, %w[c d e]

    redis.sinter(first, second, third).should eq %w[c]
    redis.sinter([first, second, third]).should eq %w[c]
  ensure
    redis.del second, third if second && third
  end

  test "can store the intersection of multiple sets into a destination set" do
    first = key
    second = random_key
    third = random_key
    destination = random_key

    begin
      redis.sadd first, %w[a b c]
      redis.sadd second, %w[b c d]
      redis.sadd third, %w[c d e]

      redis.sinterstore(destination, first, second, third).should eq 1
      redis.sinterstore(destination, [first, second, third]).should eq 1
    ensure
      redis.del second, third, destination
    end
  end

  if test.server_version >= Version["7.0.0"]
    it "gets the cardinality of the intersection of multiple sets" do
      first = random_key
      second = random_key
      third = random_key

      begin
        redis.sadd first, %w[a b c d]
        redis.sadd second, %w[b c d e]
        redis.sadd third, %w[c d e f]

        redis.sintercard([first, second, third]).should eq 2 # %w[c d]
      ensure
        redis.del first, second, third
      end
    end
  end

  test "can get the union of multiple sets" do
    first = key
    second = random_key
    third = random_key

    begin
      redis.sadd first, %w[a b c]
      redis.sadd second, %w[b c d]
      redis.sadd third, %w[c d e]

      union = redis.sunion(first, second, third)
      union.should contain "a"
      union.should contain "b"
      union.should contain "c"
      union.should contain "d"
      union.should contain "e"

      union = redis.sunion([first, second, third])
      union.should contain "a"
      union.should contain "b"
      union.should contain "c"
      union.should contain "d"
      union.should contain "e"
    ensure
      redis.del first, second, third
    end
  end

  test "can store the union of multiple sets" do
    first = key
    second = random_key
    third = random_key
    destination = random_key

    begin
      redis.sadd first, %w[a b c]
      redis.sadd second, %w[b c d]
      redis.sadd third, %w[c d e]

      redis.sunionstore(destination, first, second, third).should eq 5
      redis.sunionstore(destination, [first, second, third]).should eq 5
    ensure
      redis.del first, second, third, destination
    end
  end

  if test.server_version >= Version["8.10.0"]
    it "can return the cardinality of the union of multiple sets" do
      first = random_key
      second = random_key
      third = random_key

      begin
        redis.sadd first, %w[a b c]
        redis.sadd second, %w[b c d]
        redis.sadd third, %w[c d e]

        redis.sunioncard([first, second, third]).should eq 5
        redis.sunioncard([first, second, third], limit: 4).should eq 4
      ensure
        redis.unlink first, second, third
      end
    end
  end

  test "can determine the number of members of a set" do
    redis.sadd key, "a"
    redis.scard(key).should eq 1
    redis.sadd key, "b", "c"
    redis.scard(key).should eq 3
  end

  test "can move a member from one set to another" do
    source = key
    destination = random_key

    begin
      redis.sadd source, %w[a b c]
      redis.smove(source, destination, "a").should eq 1
      redis.smove(source, destination, "doesn't exist").should eq 0
    ensure
      redis.del source, destination
    end
  end

  test "can scan a set" do
    values = Array.new(1_000, &.to_s).to_set

    redis.sadd key, values
    redis.sscan_each key do |key|
      values.delete key
    end

    values.should be_empty
  end

  test "can scan a set as an iterator" do
    values = Array.new(1000) { Random::Secure.hex }.to_set

    redis.sadd key, values
    redis.sscan_each(key, count: 10).each do |key|
      values.delete key
    end

    values.should be_empty
  end
end

private def close_to(number : Int64)
  NumberCloseTo.new(number)
end

private struct NumberCloseTo(T)
  getter target : T

  def initialize(@target, @accepted_delta = 10)
  end

  def ==(other : Int)
    (other - target).abs < @accepted_delta
  end
end

struct Int
  def ==(other : NumberCloseTo)
    other == self
  end
end
