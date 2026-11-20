import java.io.*;
import java.util.*;

/**
 * Handles RDB configuration (CONFIG GET), KEYS lookup, and startup RDB snapshot loading.
 */
public class RdbHandler
{
    public static String dir = "";
    public static String dbfilename = "";

    public static String handleConfig(List<String> args)
    {
        if (args.size() >= 3 && "GET".equalsIgnoreCase(args.get(1)))
        {
            List<String> res = new ArrayList<>();
            for (int i = 2; i < args.size(); i++)
            {
                String param = args.get(i);
                if ("dir".equalsIgnoreCase(param))
                {
                    res.add(param);
                    res.add(dir);
                }
                else if ("dbfilename".equalsIgnoreCase(param))
                {
                    res.add(param);
                    res.add(dbfilename);
                }
            }
            return Resp.stringArray(res);
        }
        return Resp.error("unsupported CONFIG subcommand");
    }

    public static String handleKeys(List<String> args)
    {
        for (String key : new ArrayList<>(Storage.store.keySet()))
        {
            Storage.purgeIfExpired(key);
        }
        Set<String> keys = new LinkedHashSet<>(Storage.store.keySet());
        keys.addAll(Storage.listStore.keySet());
        keys.addAll(Storage.streamStore.keySet());
        keys.addAll(Storage.zsetStore.keySet());
        return Resp.stringArray(new ArrayList<>(keys));
    }

    /** Loads keys, values, and expiry timestamps from the configured RDB file if it exists. */
    public static void load()
    {
    	String dir = ServerConfig.get("dir");
         String dbfilename = ServerConfig.get("dbfilename");
	if (dir.isEmpty() || dbfilename.isEmpty()) return;
         File file = new File(dir, dbfilename);
         if (!file.exists()) return;
        try (InputStream in = new BufferedInputStream(new FileInputStream(file)))
        {
            // Skip 9-byte header ("REDIS0011")
            in.readNBytes(9);

            int op;
            while ((op = in.read()) != -1)
            {
                if (op == 0xFF)
                {
                    break;
                }
                else if (op == 0xFA)
                {
                    // Metadata key and value
                    readString(in);
                    readString(in);
                }
                else if (op == 0xFE)
                {
                    // Database selector index
                    readLength(in);
                }
                else if (op == 0xFB)
                {
                    // Hash table sizes (keys table + expiry table)
                    readLength(in);
                    readLength(in);
                }
                else if (op == 0xFC)
                {
                    long expiryMs = readLittleEndianLong(in);
                    int valueType = in.read();
                    readEntry(in, valueType, expiryMs);
                }
                else if (op == 0xFD)
                {
                    long expiryMs = readLittleEndianInt(in) * 1000L;
                    int valueType = in.read();
                    readEntry(in, valueType, expiryMs);
                }
                else
                {
                    readEntry(in, op, null);
                }
            }
        }
        catch (IOException e)
        {
            System.out.println("RDB load exception: " + e.getMessage());
        }
    }

    private static void readEntry(InputStream in, int valueType, Long expiryMs) throws IOException
    {
        String key = readString(in);
        String val = readString(in);
        Storage.store.put(key, val);
        if (expiryMs != null)
        {
            Storage.expiryStore.put(key, expiryMs);
        }
    }

    private static int readLength(InputStream in) throws IOException
    {
        int first = in.read();
        return readLengthFromFirstByte(in, first);
    }

    private static int readLengthFromFirstByte(InputStream in, int first) throws IOException
    {
        int type = (first & 0xC0) >> 6;
        if (type == 0)
        {
            return first & 0x3F;
        }
        if (type == 1)
        {
            return ((first & 0x3F) << 8) | (in.read() & 0xFF);
        }
        if (type == 2)
        {
            return ((in.read() & 0xFF) << 24)
                 | ((in.read() & 0xFF) << 16)
                 | ((in.read() & 0xFF) << 8)
                 | (in.read() & 0xFF);
        }
        return -1;
    }

    private static String readString(InputStream in) throws IOException
    {
        int first = in.read();
        int type = (first & 0xC0) >> 6;
        if (type != 3)
        {
            int len = readLengthFromFirstByte(in, first);
            return new String(in.readNBytes(len), java.nio.charset.StandardCharsets.ISO_8859_1);
        }

        int format = first & 0x3F;
        if (format == 0)
        {
            return String.valueOf((byte) in.read());
        }
        if (format == 1)
        {
            short val = (short) ((in.read() & 0xFF) | ((in.read() & 0xFF) << 8));
            return String.valueOf(val);
        }
        if (format == 2)
        {
            return String.valueOf((int) readLittleEndianInt(in));
        }
        return "";
    }

    private static long readLittleEndianInt(InputStream in) throws IOException
    {
        long b0 = in.read() & 0xFFL;
        long b1 = in.read() & 0xFFL;
        long b2 = in.read() & 0xFFL;
        long b3 = in.read() & 0xFFL;
        return b0 | (b1 << 8) | (b2 << 16) | (b3 << 24);
    }

    private static long readLittleEndianLong(InputStream in) throws IOException
    {
        long val = 0;
        for (int i = 0; i < 8; i++)
        {
            val |= (in.read() & 0xFFL) << (i * 8);
        }
        return val;
    }
}
