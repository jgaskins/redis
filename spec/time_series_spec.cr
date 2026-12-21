require "./spec_helper"

require "../src/time_series"

redis = Redis::Client.new
define_test redis
runner = TestRunner.new(redis)

if runner.has_module? "timeseries"
  describe Redis::TimeSeries do
    test "creates a TimeSeries key" do
      redis.ts.create key,
        retention: 1.day,
        encoding: :compressed,
        chunk_size: 128, # what does this mean?
        duplicate_policy: :first,
        labels: {"sensor_id" => 123}

      info = Redis.to_hash(redis.ts.info(key).as(Array))
      info["totalSamples"].should eq 0
    end

    test "gets the last datapoint for a key" do
      ts = 1.second.ago
      redis.ts.create key,
        retention: 1.week,
        duplicate_policy: :first,
        labels: {"test" => UUID.random.to_s}

      redis.ts.add key, ts, 1i64

      redis.ts.get(key).should eq [ts.to_unix_ms, "1"]
    end

    test "gets a range for keys" do
      2.times do
        redis.ts.add "mrange-test:foo=included", 1i64,
          retention: 1.minute,
          on_duplicate: :sum,
          labels: {"foo" => "included"}
        redis.ts.add "mrange-test:foo=excluded", 1i64,
          retention: 1.minute,
          on_duplicate: :sum,
          labels: {"foo" => "excluded"}
      end

      result = redis.ts.mrange 1.day.ago...,
        filter: "foo=included",
        # TODO: Aggregating mitigates flakiness here, but does not 100% fix it
        aggregation: redis.ts.aggregation(:sum, 1.minute)

      response = Redis::TimeSeries::MRangeResponse.new(result)
      response["mrange-test:foo=included"]
        .datapoints
        .first
        .value.should eq 2
    ensure
      redis.del "mrange-test:foo=included", "mrange-test:foo=excluded"
    end

    test "gets a range aligned" do
      now = Time.unix_ms Time.utc.to_unix_ms
      start = now - 15.seconds
      included = now - 1.millisecond
      labels = {"name" => "mrange-alignment-test"}
      redis.ts.add key, value: 1i64, timestamp: start, labels: labels
      redis.ts.add key, value: 2i64, timestamp: included, labels: labels
      redis.ts.add key, value: 4i64, timestamp: now, labels: labels

      result = redis.ts.mrange start..now,
        aggregation: redis.ts.aggregation(
          aggregator: :sum,
          bucket_duration: 10.seconds,
          align: :end,
        ),
        filter: "name=mrange-alignment-test"
      response = Redis::TimeSeries::MRangeResponse.new(result)
      response[key].datapoints.should eq [
        Redis::TimeSeries::Datapoint.new(
          timestamp: now - 20.seconds,
          value: 1.0,
        ),
        Redis::TimeSeries::Datapoint.new(
          timestamp: now - 10.seconds,
          value: 2.0,
        ),
        Redis::TimeSeries::Datapoint.new(
          timestamp: now,
          value: 4.0,
        ),
      ]
    end


    if runner.server_version >= Version["8.10.0"]
      it "runs ts.nrange" do
        one = random_key
        two = random_key
        now = Time.utc
        start = now - 1.hour
        # First timestamp we add is 30 seconds ago
        bucket = start.to_unix_ms - 30_000 + ((now.to_unix_ms - start.to_unix_ms) // 10_000) * 10_000

        begin
          redis.pipeline do |redis|
            redis.ts.create one, labels: {"series" => "one", "name" => "foo"}
            redis.ts.create two, labels: {"series" => "two", "name" => "foo"}

            redis.ts.add one, now - 30.seconds, 4.2
            redis.ts.add two, now - 30.seconds, 6.9
            redis.ts.add one, now, 4.2
            redis.ts.add two, now, 6.9
          end

          result = redis.ts.nrange [one, two], start...,
            count: 10,
            aggregation: redis.ts.aggregation(
              aggregator: :sum,
              bucket_duration: 10.seconds,
              align: :start,
              buckettimestamp: :start,
            )

          rows = result.as(Array)
          rows.size.should eq 2

          timestamp, values = rows.first.as(Array)
          timestamp.should eq bucket
          values.as(Array)
            .map { |value| value.as(String).to_f64 }
            .should eq [4.2, 6.9]
        ensure
          redis.unlink one, two
        end
      end

      it "runs ts.nrevrange" do
        one = random_key
        two = random_key
        now = Time.utc
        start = now - 1.hour
        bucket = start.to_unix_ms + ((now.to_unix_ms - start.to_unix_ms) // 10_000) * 10_000

        begin
          redis.pipeline do |redis|
            redis.ts.create one, labels: {"series" => "one", "name" => "foo"}
            redis.ts.create two, labels: {"series" => "two", "name" => "foo"}

            redis.ts.add one, now - 30.seconds, 4.2
            redis.ts.add two, now - 30.seconds, 6.9
            redis.ts.add one, now, 4.2
            redis.ts.add two, now, 6.9
          end

          result = redis.ts.nrevrange [one, two], start...,
            count: 10,
            aggregation: redis.ts.aggregation(
              aggregator: :sum,
              bucket_duration: 10.seconds,
              align: :start,
              buckettimestamp: :start,
            )

          rows = result.as(Array)
          rows.size.should eq 2

          latest_timestamp, latest_values = rows.first.as(Array)
          latest_timestamp.should eq bucket
          latest_values.as(Array).map { |value| value.as(String).to_f64 }
            .should eq [4.2, 6.9]

          earliest_timestamp, earliest_values = rows.last.as(Array)
          earliest_timestamp.should eq bucket - 30_000
          earliest_values.as(Array).map { |value| value.as(String).to_f64 }
            .should eq [4.2, 6.9]
        ensure
          redis.unlink one, two
        end
      end
    end

    it "gets the index names for a given filter" do
      included_key = UUID.random.to_s
      excluded_key = UUID.random.to_s

      begin
        name_label = UUID.random.to_s
        redis.ts.create included_key, labels: {"name" => name_label}
        redis.ts.create excluded_key, labels: {"name" => UUID.random.to_s}

        names = redis.ts.queryindex("name=#{name_label}").as(Array)

        names.should contain included_key
        names.should_not contain excluded_key
      ensure
        redis.unlink included_key, excluded_key
      end
    end
  end
end
