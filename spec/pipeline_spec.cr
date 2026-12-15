require "./spec_helper"

module Redis
  describe Pipeline do
    it "discards the connection when Redis disconnects between pipeline replies" do
      uri = URI.parse(ENV.fetch("REDIS_URL", "redis:///"))
      uri.query_params = URI::Params{"initial_pool_size" => "1", "max_pool_size" => "1"}
      redis = Client.new(uri)

      begin
        error = expect_raises Pipeline::ResolutionError, "pipeline item 1" do
          redis.pipeline do |pipe|
            # Redis replies OK to QUIT, and then closes the connection before replying to PING.
            pipe.run({"quit"})
            pipe.run({"ping"})
          end
        end

        # Reading the 2nd reply will get an IO::Error from Redis::Parser#read.
        error.cause.should be_a IO::Error

        # The connection should be closed and removed from the pool.
        redis.@pool.stats.open_connections.should eq 0

        # The next pipeline should get a new connection from the pool.
        redis.pipeline do |pipe|
          pipe.run({"ping"})
        end.should eq ["PONG"]
      ensure
        redis.close
      end
    end
  end
end
