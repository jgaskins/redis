module Redis
  struct Writer
    CRLF = "\r\n"

    getter io : IO

    def initialize(@io)
    end

    def encode(values : Tuple) : Nil
      io << '*' << values.size << CRLF
      values.each do |part|
        encode part
      end
    end

    def encode(values : Enumerable(String | Bytes | Int64)) : Nil
      io << '*' << values.size << CRLF
      values.each do |part|
        encode part
      end
    end

    def encode(data : String | Bytes) : Nil
      io << '$' << data.bytesize << CRLF
      io.write data.to_slice
      io << CRLF
    end

    def encode(int : Int) : Nil
      # The annoying part of Redis using base-10 representations of ints over
      # the wire. This would've been trivial without a loop if Redis used a
      # binary protocol.
      digit_count = int.negative? ? 2 : 1
      remaining = int
      until (remaining = remaining.tdiv(10)).zero?
        digit_count &+= 1
      end

      io << '$' << digit_count << CRLF << int << CRLF
    end
  end
end
