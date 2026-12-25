require "./spec_helper"

describe Redis::Writer do
  buffer = IO::Memory.new
  writer = Redis::Writer.new(buffer)

  before_each { buffer.clear }

  it "writes strings" do
    writer.encode "foo"

    buffer.to_s.should eq "$3\r\nfoo\r\n"
  end

  # We cut the optimization at 512 bytes, so we need to make sure we're testing
  # on both sides of it.
  [0, 1, 9, 10, 99, 100, 512, 513, 999, 1_000, 100_000].each do |bytesize|
    it "writes strings and slices of #{bytesize} bytes" do
      string = "x" * bytesize
      expected = "$#{bytesize}\r\n#{string}\r\n"

      writer.encode string
      buffer.to_s.should eq expected

      buffer.clear
      writer.encode string.to_slice
      buffer.to_s.should eq expected
    end
  end

  it "writes the size of multibyte strings in bytes" do
    writer.encode "é"

    buffer.to_s.should eq "$2\r\né\r\n"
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
