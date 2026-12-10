using System;
using System.Buffers;
using System.Buffers.Binary;
using System.Diagnostics;
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Unicode;
using Orleans.Serialization.Buffers;
using Orleans.Serialization.WireProtocol;

namespace Orleans.Serialization.Codecs
{
    /// <summary>
    /// Serializer for <see cref="string"/>.
    /// </summary>
    [RegisterSerializer]
    public sealed class StringCodec : IFieldCodec<string>
    {
        /// <inheritdoc />
        [return: System.Diagnostics.CodeAnalysis.MaybeNull]
        string IFieldCodec<string>.ReadValue<TInput>(ref Reader<TInput> reader, Field field) => ReadValue(ref reader, field);

        /// <summary>
        /// Reads a value.
        /// </summary>
        /// <typeparam name="TInput">The reader input type.</typeparam>
        /// <param name="reader">The reader.</param>
        /// <param name="field">The field.</param>
        /// <returns>The value.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        [return: System.Diagnostics.CodeAnalysis.MaybeNull]
        public static string ReadValue<TInput>(ref Reader<TInput> reader, Field field)
        {
            if (field.WireType == WireType.Reference)
            {
                return ReferenceCodec.ReadReference<string, TInput>(ref reader, field);
            }

            field.EnsureWireType(WireType.LengthPrefixed);
            var result = ReadRaw(ref reader, reader.ReadVarUInt32());
            ReferenceCodec.RecordObject(reader.Session, result);
            return result;
        }

        /// <summary>
        /// Reads the raw string content.
        /// </summary>
        /// <typeparam name="TInput">The reader input type.</typeparam>
        /// <param name="reader">The reader.</param>
        /// <param name="numBytes">Encoded string length in bytes.</param>
        /// <returns>The decoded string.</returns>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static string ReadRaw<TInput>(ref Reader<TInput> reader, uint numBytes)
        {
            reader.EnsureAvailable(numBytes);
            if (numBytes > int.MaxValue)
                ThrowInvalidSizeException(numBytes);

            if (reader.TryReadBytes((int)numBytes, out var span))
                return Encoding.UTF8.GetString(span);

            return ReadMultiSegment(ref reader, numBytes);
        }

        private static string ReadMultiSegment<TInput>(ref Reader<TInput> reader, uint numBytes)
        {
            var array = ArrayPool<byte>.Shared.Rent((int)numBytes);
            var span = array.AsSpan(0, (int)numBytes);
            reader.ReadBytes(span);
            var res = Encoding.UTF8.GetString(span);
            ArrayPool<byte>.Shared.Return(array);
            return res;
        }

        private static void ThrowInvalidSizeException(uint numBytes) => throw new IndexOutOfRangeException(
            $"The declared string length, {numBytes}, exceeds the maximum supported length.");

        void IFieldCodec<string>.WriteField<TBufferWriter>(ref Writer<TBufferWriter> writer, uint fieldIdDelta, [System.Diagnostics.CodeAnalysis.AllowNull] Type expectedType, [System.Diagnostics.CodeAnalysis.AllowNull] string value)
        {
            if (ReferenceCodec.TryWriteReferenceField(ref writer, fieldIdDelta, expectedType, value))
                return;

            writer.WriteFieldHeader(fieldIdDelta, expectedType, typeof(string), WireType.LengthPrefixed);
            WriteLengthPrefixed(ref writer, value);
        }

        /// <summary>
        /// Writes a field without type info (expected type is statically known).
        /// </summary>
        /// <typeparam name="TBufferWriter">The buffer writer type.</typeparam>
        /// <param name="writer">The writer.</param>
        /// <param name="fieldIdDelta">The field identifier delta.</param>
        /// <param name="value">The value.</param>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        [System.Diagnostics.CodeAnalysis.SuppressMessage("Design", "CA1062:Validate arguments of public methods", Justification = "ReferenceCodec handles null values before the string is accessed.")]
        public static void WriteField<TBufferWriter>(ref Writer<TBufferWriter> writer, uint fieldIdDelta, [System.Diagnostics.CodeAnalysis.AllowNull] string value) where TBufferWriter : IBufferWriter<byte>
        {
            if (ReferenceCodec.TryWriteReferenceFieldExpected(ref writer, fieldIdDelta, value))
            {
                return;
            }

            writer.WriteFieldHeaderExpected(fieldIdDelta, WireType.LengthPrefixed);
            WriteLengthPrefixed(ref writer, value);
        }

        internal static void WriteFieldSPAN(ref Writer<Buffers.Adaptors.SpanBufferWriter> writer, uint fieldIdDelta, [System.Diagnostics.CodeAnalysis.AllowNull] string value)
        {
            if (ReferenceCodec.TryWriteReferenceFieldExpected(ref writer, fieldIdDelta, value))
            {
                return;
            }

            writer.WriteFieldHeaderExpected(fieldIdDelta, WireType.LengthPrefixed);
            WriteLengthPrefixed(ref writer, value);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static void WriteLengthPrefixed<TBufferWriter>(ref Writer<TBufferWriter> writer, string value) where TBufferWriter : IBufferWriter<byte>
        {
#if NET
            // At most three UTF-8 bytes per UTF-16 code unit means 42 units always fit a one-byte length prefix.
            var destination = writer.WritableSpan;
            if (value.Length <= 42)
            {
                if (destination.Length > value.Length * 3)
                {
                    var numBytes = Encoding.UTF8.GetBytes(value, destination[1..]);
                    destination[0] = (byte)(((uint)numBytes << 1) + 1);
                    writer.AdvanceSpan(numBytes + 1);
                    return;
                }
            }
            else
            {
                var prefix = (int)((uint)BitOperations.Log2((uint)value.Length * 3) / 7);
                if ((uint)destination.Length > (uint)(prefix + value.Length * 3))
                {
                    Unsafe.As<byte, ulong>(ref MemoryMarshal.GetReference(destination)) = 0;
                    var numBytes = Encoding.UTF8.GetBytes(value, destination[(prefix + 1)..]);
                    Unsafe.As<byte, ulong>(ref MemoryMarshal.GetReference(destination)) |= (ulong)(((uint)numBytes << 1) + 1) << prefix;
                    writer.AdvanceSpan(prefix + 1 + numBytes);
                    return;
                }
            }

            WriteLengthPrefixedSlow(ref writer, value);
#else
            var byteCount = Encoding.UTF8.GetByteCount(value);
            writer.WriteVarUInt32((uint)byteCount);
            WriteRaw(ref writer, value, byteCount);
#endif
        }

#if NET
        [MethodImpl(MethodImplOptions.NoInlining)]
        private static void WriteLengthPrefixedSlow<TBufferWriter>(ref Writer<TBufferWriter> writer, string value) where TBufferWriter : IBufferWriter<byte>
        {
            var minLength = Math.Min(sizeof(ulong) + value.Length, Writer<TBufferWriter>.MaxMultiSegmentSizeHint);
            if (writer.WritableSpan.Length < minLength)
            {
                writer.Allocate(minLength);
            }

            var destination = writer.WritableSpan;
            var prefix = (int)((uint)BitOperations.Log2((uint)value.Length * 3) / 7);
            MemoryMarshal.Write(destination, 0ul);
            if (Utf8.FromUtf16(value, destination[(prefix + 1)..], out var charsRead, out var numBytes) == OperationStatus.Done)
            {
                Unsafe.As<byte, ulong>(ref MemoryMarshal.GetReference(destination)) |= (ulong)(((uint)numBytes << 1) + 1) << prefix;
                writer.AdvanceSpan(prefix + 1 + numBytes);
                return;
            }

            // If the current buffer was too small, then the rest of the string must be scanned to get an exact byte length.
            var input = value.AsSpan(charsRead);
            var remainingBytes = Encoding.UTF8.GetByteCount(input);
            Unsafe.As<byte, ulong>(ref MemoryMarshal.GetReference(destination)) |= (((ulong)(uint)(numBytes + remainingBytes) << 1) + 1) << prefix;
            writer.AdvanceSpan(prefix + 1 + numBytes);

            while (true)
            {
                writer.Allocate(Math.Min(remainingBytes, Writer<TBufferWriter>.MaxMultiSegmentSizeHint));
                var status = Utf8.FromUtf16(input, writer.WritableSpan, out var charsUsed, out var bytesWritten);
                writer.AdvanceSpan(bytesWritten);

                if (status == OperationStatus.Done)
                {
                    Debug.Assert(charsUsed == input.Length && bytesWritten == remainingBytes);
                    break;
                }

                remainingBytes -= bytesWritten;
                input = input[charsUsed..];
            }
        }
#endif

        /// <summary>
        /// Writes the raw string content.
        /// </summary>
        /// <typeparam name="TBufferWriter">The buffer writer type.</typeparam>
        /// <param name="writer">The writer.</param>
        /// <param name="value">String to be encoded.</param>
        /// <param name="numBytes">Encoded string length in bytes.</param>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static void WriteRaw<TBufferWriter>(ref Writer<TBufferWriter> writer, string value, int numBytes) where TBufferWriter : IBufferWriter<byte>
        {
            if (numBytes < 512)
            {
                writer.EnsureContiguous(numBytes);
            }

            var currentSpan = writer.WritableSpan;

            // If there is enough room in the current span for the encoded data,
            // then encode directly into the output buffer.
            if (numBytes <= currentSpan.Length)
            {
                writer.AdvanceSpan(Encoding.UTF8.GetBytes(value, currentSpan));
            }
            else
            {
                WriteMultiSegment(ref writer, value, numBytes);
            }
        }

        private static void WriteMultiSegment<TBufferWriter>(ref Writer<TBufferWriter> writer, string value, int remainingBytes) where TBufferWriter : IBufferWriter<byte>
        {
            var encoder = Encoding.UTF8.GetEncoder();
            var input = value.AsSpan();

            while (true)
            {
                encoder.Convert(input, writer.WritableSpan, true, out var charsUsed, out var bytesWritten, out var completed);
                writer.AdvanceSpan(bytesWritten);

                if (completed)
                {
                    Debug.Assert(charsUsed == input.Length && bytesWritten == remainingBytes);
                    break;
                }

                remainingBytes -= bytesWritten;
                input = input[charsUsed..];

                writer.Allocate(Math.Min(remainingBytes, Writer<TBufferWriter>.MaxMultiSegmentSizeHint));
            }
        }
    }
}
