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
      slice = data.to_slice

      if slice.size <= 512
        # "$512\r\n" (6) + 512 bytes + "\r\n" (2)
        buffer = uninitialized UInt8[520]

        # The bytesize of the bulk-string header can be anywhere from 4 (`$1\r\n`)
        # to 6 (`$512\r\n`), so we make room for the longest possible one and fill
        # it in from right to left.
        data_start = buffer.to_unsafe + 6
        slice.copy_to data_start, slice.size
        data_end = data_start + slice.size
        data_end[0] = '\r'.ord.to_u8!
        data_end[1] = '\n'.ord.to_u8!
        ptr = prepend_bulk_string_header data_start, slice.size

        io.write Slice.new(ptr, (data_end + 2 - ptr).to_i32!)
      else
        header = uninitialized UInt8[16]
        header_end = header.to_unsafe + header.size
        ptr = prepend_bulk_string_header header_end, slice.size

        io.write Slice.new(ptr, (header_end - ptr).to_i32!)
        io.write slice
        io.write CRLF.to_slice
      end
    end

    def encode(int : Int::Primitive) : Nil
      # Redis uses base-10 representations of ints over the wire. Each write to
      # the `IO` buffer costs more than formatting the digits, so we build the
      # entire bulk string on the stack, from right to left, and write it all at
      # once. Going right to left also means we don't need to know the digit
      # count up front.

      # The longest possible int value as a string is `Int128::MIN` at 47 bytes:
      # "$40\r\n" (5) + sign and digits (40) + "\r\n" (2). We don't *actually*
      # need to support 128-bit ints because the Redis server doesn't, but we
      # don't really gain anything by cutting it off at 64 bits. None of our
      # methods deal in 64-bit ints, so this would have to be someone calling
      # `Commands#run` manually.
      buffer = uninitialized UInt8[48]
      buffer_end = buffer.to_unsafe + buffer.size

      ptr = prepend_crlf buffer_end
      data_end = ptr

      # Clever hack to work around two's-complement representations of signed
      # integers having room for one more negative number than positive.
      # Basically, `UInt8` has a range of `-128..127`, so we can't run
      # `-128_i8.abs`. We have to make the number unsigned (so it has more range
      # on the positive side) and subtract it from 0. Completely unintuitive,
      # but it's the only way I found that supports the "build the payload on
      # the stack" approach for better performance.
      magnitude = int.to_unsigned!
      magnitude = magnitude.class.zero &- magnitude if int.negative?

      ptr = prepend_digits(ptr, magnitude)
      ptr = prepend(ptr, '-') if int.negative?

      ptr = prepend_bulk_string_header ptr, (data_end - ptr).to_i32!

      io.write Slice.new(ptr, (buffer_end - ptr).to_i32!)
    end

    private def prepend_bulk_string_header(ptr : UInt8*, bytesize : Int32) : UInt8*
      ptr = prepend_crlf(ptr)
      ptr = prepend_digits(ptr, bytesize.to_u32!)
      prepend(ptr, '$')
    end

    private def prepend_digits(ptr : UInt8*, int : Int::Unsigned) : UInt8*
      loop do
        quotient = int.unsafe_div(10)
        ptr -= 1
        ptr.value = '0'.ord.to_u8! &+ (int &- quotient &* 10).to_u8!
        int = quotient
        break if int.zero?
      end
      ptr
    end

    private def prepend_crlf(ptr : UInt8*) : UInt8*
      prepend(prepend(ptr, '\n'), '\r')
    end

    private def prepend(ptr : UInt8*, char : Char) : UInt8*
      ptr -= 1
      ptr.value = char.ord.to_u8!
      ptr
    end
  end
end
