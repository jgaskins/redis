require "./spec_helper"

describe Redis::Writer do
  buffer = IO::Memory.new
  writer = Redis::Writer.new(buffer)

  before_each { buffer.clear }

  it "writes strings" do
    writer.encode "foo"

    buffer.to_s.should eq "$3\r\nfoo\r\n"
  end

  it "writes arrays of strings" do
    writer.encode %w[one two three]

    buffer.to_s.should eq "*3\r\n$3\r\none\r\n$3\r\ntwo\r\n$5\r\nthree\r\n"
  end

  describe "writing integers" do
    [
      Int64::MIN,
      -10_000_000_000,
      -9_999_999_999,
      -1_000_000_000,
      -999_999_999,
      -100_000_000,
      -99_999_999,
      -10_000_000,
      -9_999_999,
      -1_000_000,
      -999_999,
      -100_000,
      -99_999,
      -10_000,
      -9_999,
      -1_000,
      -999,
      -100,
      -99,
      -10,
      -9,
      -1,
      0,
      1,
      9,
      10,
      99,
      100,
      999,
      1_000,
      9_999,
      10_000,
      99_999,
      100_000,
      999_999,
      1_000_000,
      9_999_999,
      10_000_000,
      99_999_999,
      100_000_000,
      999_999_999,
      1_000_000_000,
      9_999_999_999,
      10_000_000_000,
      99_999_999_999,
      100_000_000_000,
      Int64::MAX,
    ].each do |int|
      it "writes int: #{int}" do
        writer.encode int

        buffer.to_s.should eq "$#{int.to_s.bytesize}\r\n#{int}\r\n"
      end
    end
  end
end
