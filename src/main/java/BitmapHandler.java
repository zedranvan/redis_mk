import java.nio.charset.StandardCharsets;
import java.util.*;

/**
 * Implements Redis Bitmap commands: SETBIT, GETBIT, BITCOUNT, BITOP.
 * Interoperates directly with Storage.store strings using 1-to-1 ISO-8859-1 byte mapping.
 */
public class BitmapHandler
{
    public static String setbit(List<String> args)
    {
        String key = args.get(1);
        int offset = Integer.parseInt(args.get(2));
        int bitValue = Integer.parseInt(args.get(3));

        Storage.purgeIfExpired(key);
        byte[] bytes = getBytes(key);

        int byteIndex = offset / 8;
        int bitIndex = 7 - (offset % 8);
        if (byteIndex >= bytes.length)
        {
            bytes = Arrays.copyOf(bytes, byteIndex + 1);
        }

        int oldBit = (bytes[byteIndex] >> bitIndex) & 1;
        if (bitValue == 1)
        {
            bytes[byteIndex] |= (byte) (1 << bitIndex);
        }
        else
        {
            bytes[byteIndex] &= (byte) ~(1 << bitIndex);
        }

        putBytes(key, bytes);
        return Resp.integer(oldBit);
    }

    public static String getbit(List<String> args)
    {
        String key = args.get(1);
        int offset = Integer.parseInt(args.get(2));

        Storage.purgeIfExpired(key);
        byte[] bytes = getBytes(key);

        int byteIndex = offset / 8;
        if (byteIndex >= bytes.length)
        {
            return Resp.integer(0);
        }
        int bitIndex = 7 - (offset % 8);
        return Resp.integer((bytes[byteIndex] >> bitIndex) & 1);
    }

    public static String bitcount(List<String> args)
    {
        String key = args.get(1);
        Storage.purgeIfExpired(key);
        byte[] bytes = getBytes(key);
        if (bytes.length == 0)
        {
            return Resp.integer(0);
        }

        int start = 0;
        int end = bytes.length - 1;
        if (args.size() >= 4)
        {
            start = Integer.parseInt(args.get(2));
            end = Integer.parseInt(args.get(3));
            if (start < 0) start = Math.max(0, bytes.length + start);
            if (end < 0) end = bytes.length + end;
            if (end >= bytes.length) end = bytes.length - 1;
            if (start >= bytes.length || start > end || end < 0)
            {
                return Resp.integer(0);
            }
        }

        long count = 0;
        for (int i = start; i <= end; i++)
        {
            count += Integer.bitCount(bytes[i] & 0xFF);
        }
        return Resp.integer(count);
    }

    public static String bitop(List<String> args)
    {
        String op = args.get(1).toUpperCase();
        String destKey = args.get(2);

        List<byte[]> sources = new ArrayList<>(args.size() - 3);
        int maxLen = 0;
        for (int i = 3; i < args.size(); i++)
        {
            String srcKey = args.get(i);
            Storage.purgeIfExpired(srcKey);
            byte[] srcBytes = getBytes(srcKey);
            sources.add(srcBytes);
            if (srcBytes.length > maxLen)
            {
                maxLen = srcBytes.length;
            }
        }

        byte[] result = new byte[maxLen];
        for (int i = 0; i < maxLen; i++)
        {
            int acc = getByteOrZero(sources.get(0), i);
            if ("NOT".equals(op))
            {
                acc = (~acc) & 0xFF;
            }
            else
            {
                for (int k = 1; k < sources.size(); k++)
                {
                    int b = getByteOrZero(sources.get(k), i);
                    if ("AND".equals(op)) acc &= b;
                    else if ("OR".equals(op)) acc |= b;
                    else if ("XOR".equals(op)) acc ^= b;
                }
            }
            result[i] = (byte) acc;
        }

        if (maxLen == 0)
        {
            Storage.store.remove(destKey);
            Storage.expiryStore.remove(destKey);
            Storage.touchKey(destKey);
        }
        else
        {
            putBytes(destKey, result);
        }
        return Resp.integer(maxLen);
    }

    private static int getByteOrZero(byte[] arr, int index)
    {
        return (index < arr.length) ? (arr[index] & 0xFF) : 0;
    }

    private static byte[] getBytes(String key)
    {
        String val = Storage.store.get(key);
        return (val == null) ? new byte[0] : val.getBytes(StandardCharsets.ISO_8859_1);
    }

    private static void putBytes(String key, byte[] bytes)
    {
        Storage.store.put(key, new String(bytes, StandardCharsets.ISO_8859_1));
        Storage.expiryStore.remove(key);
        Storage.touchKey(key);
    }
}
