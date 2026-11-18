import java.util.*;
import java.util.concurrent.CopyOnWriteArrayList;

public class StreamHandler
{
    public static int compareStreamId(String idA, String idB)
    {
        String[] partsA = idA.split("-");
        String[] partsB = idB.split("-");
        long timeA = Long.parseLong(partsA[0]);
        long seqA = Long.parseLong(partsA[1]);
        long timeB = Long.parseLong(partsB[0]);
        long seqB = Long.parseLong(partsB[1]);

        if (timeA != timeB)
        {
            return Long.compare(timeA, timeB);
        }
        return Long.compare(seqA, seqB);
    }

    public static String normalizeStreamId(String id, boolean isStart)
    {
        if ("-".equals(id)) return "0-0";
        if ("+".equals(id)) return Long.MAX_VALUE + "-" + Long.MAX_VALUE;
        if (!id.contains("-"))
        {
            return isStart ? (id + "-0") : (id + "-" + Long.MAX_VALUE);
        }
        return id;
    }

    public static String xadd(List<String> args)
    {
        String streamKey = args.get(1);
        List<StreamEntry> stream = Storage.streamStore.computeIfAbsent(streamKey, k -> new CopyOnWriteArrayList<>());

        String idOrError = resolveStreamId(stream, args.get(2));
        if (idOrError.startsWith("-"))
        {
            return idOrError;
        }

        Map<String, String> fields = parseFields(args, 3);
        stream.add(new StreamEntry(idOrError, fields));
        return Resp.bulkString(idOrError);
    }

    /** Generates or validates a monotonic stream ID; returns a RESP error string on invalid IDs. */
    private static String resolveStreamId(List<StreamEntry> stream, String rawId)
    {
        StreamEntry lastEntry = stream.isEmpty() ? null : stream.get(stream.size() - 1);
        long lastTime = -1;
        long lastSeq = -1;
        if (lastEntry != null)
        {
            String[] lastParts = lastEntry.id.split("-");
            lastTime = Long.parseLong(lastParts[0]);
            lastSeq = Long.parseLong(lastParts[1]);
        }

        if ("*".equals(rawId))
        {
            long time = System.currentTimeMillis();
            long seq = (lastEntry != null && time == lastTime) ? lastSeq + 1 : 0;
            return time + "-" + seq;
        }

        if (rawId.endsWith("-*"))
        {
            long time = Long.parseLong(rawId.split("-")[0]);
            if (lastEntry != null && time < lastTime)
            {
                return Resp.error("The ID specified in XADD is equal or smaller than the target stream top item");
            }
            long seq = (lastEntry != null && time == lastTime) ? lastSeq + 1 : (time == 0 ? 1 : 0);
            return time + "-" + seq;
        }

        String[] parts = rawId.split("-");
        long time = Long.parseLong(parts[0]);
        long seq = Long.parseLong(parts[1]);
        if (time == 0 && seq == 0)
        {
            return Resp.error("The ID specified in XADD must be greater than 0-0");
        }
        if (lastEntry != null && (time < lastTime || (time == lastTime && seq <= lastSeq)))
        {
            return Resp.error("The ID specified in XADD is equal or smaller than the target stream top item");
        }
        return rawId;
    }

    private static Map<String, String> parseFields(List<String> args, int startIdx)
    {
        Map<String, String> fields = new LinkedHashMap<>();
        for (int i = startIdx; i + 1 < args.size(); i += 2)
        {
            fields.put(args.get(i), args.get(i + 1));
        }
        return fields;
    }

    public static String xrange(List<String> args)
    {
        String streamKey = args.get(1);
        String startId = normalizeStreamId(args.get(2), true);
        String endId = normalizeStreamId(args.get(3), false);

        List<StreamEntry> stream = Storage.streamStore.get(streamKey);
        if (stream == null || stream.isEmpty()) return "*0\r\n";

        List<StreamEntry> matched = new ArrayList<>();
        for (StreamEntry entry : stream)
        {
            if (compareStreamId(entry.id, startId) >= 0 && compareStreamId(entry.id, endId) <= 0)
            {
                matched.add(entry);
            }
        }

        StringBuilder sb = new StringBuilder();
        sb.append("*").append(matched.size()).append("\r\n");
        for (StreamEntry entry : matched)
        {
            appendStreamEntry(sb, entry);
        }
        return sb.toString();
    }

    public static String xread(List<String> args)
    {
        int streamsIndex = findStreamsIndex(args);
        if (streamsIndex == -1) return Resp.error("syntax error");

        long blockTimeoutMs = parseBlockTimeout(args, streamsIndex);
        long deadline = (blockTimeoutMs == 0) ? Long.MAX_VALUE
                      : (blockTimeoutMs > 0 ? System.currentTimeMillis() + blockTimeoutMs : 0);

        int numKeys = (args.size() - (streamsIndex + 1)) / 2;
        List<String> startIds = resolveStartIds(args, streamsIndex, numKeys);

        Map<String, List<StreamEntry>> results = pollStreams(args, streamsIndex, numKeys, startIds, blockTimeoutMs, deadline);
        return results.isEmpty() ? Resp.nullArray() : formatXreadResponse(results);
    }

    private static int findStreamsIndex(List<String> args)
    {
        for (int i = 1; i < args.size(); i++)
        {
            if ("STREAMS".equalsIgnoreCase(args.get(i))) return i;
        }
        return -1;
    }

    private static long parseBlockTimeout(List<String> args, int streamsIndex)
    {
        for (int i = 1; i + 1 < streamsIndex; i++)
        {
            if ("BLOCK".equalsIgnoreCase(args.get(i)))
            {
                return Long.parseLong(args.get(i + 1));
            }
        }
        return -1;
    }

    private static List<String> resolveStartIds(List<String> args, int streamsIndex, int numKeys)
    {
        List<String> startIds = new ArrayList<>(numKeys);
        for (int k = 0; k < numKeys; k++)
        {
            String streamKey = args.get(streamsIndex + 1 + k);
            String rawId = args.get(streamsIndex + 1 + numKeys + k);
            if ("$".equals(rawId))
            {
                List<StreamEntry> stream = Storage.streamStore.get(streamKey);
                startIds.add((stream == null || stream.isEmpty()) ? "0-0" : stream.get(stream.size() - 1).id);
            }
            else
            {
                startIds.add(rawId);
            }
        }
        return startIds;
    }

    private static Map<String, List<StreamEntry>> pollStreams(
            List<String> args, int streamsIndex, int numKeys,
            List<String> startIds, long blockTimeoutMs, long deadline)
    {
        while (true)
        {
            Map<String, List<StreamEntry>> results = collectNewEntries(args, streamsIndex, numKeys, startIds);
            if (!results.isEmpty() || blockTimeoutMs == -1 || System.currentTimeMillis() >= deadline)
            {
                return results;
            }
            try
            {
                Thread.sleep(10);
            }
            catch (InterruptedException e)
            {
                return results;
            }
        }
    }

    private static Map<String, List<StreamEntry>> collectNewEntries(
            List<String> args, int streamsIndex, int numKeys, List<String> startIds)
    {
        Map<String, List<StreamEntry>> results = new LinkedHashMap<>();
        for (int k = 0; k < numKeys; k++)
        {
            String streamKey = args.get(streamsIndex + 1 + k);
            String startId = startIds.get(k);
            List<StreamEntry> stream = Storage.streamStore.get(streamKey);
            if (stream == null) continue;

            List<StreamEntry> matched = new ArrayList<>();
            for (StreamEntry entry : stream)
            {
                if (compareStreamId(entry.id, startId) > 0)
                {
                    matched.add(entry);
                }
            }
            if (!matched.isEmpty())
            {
                results.put(streamKey, matched);
            }
        }
        return results;
    }

    private static String formatXreadResponse(Map<String, List<StreamEntry>> results)
    {
        StringBuilder sb = new StringBuilder();
        sb.append("*").append(results.size()).append("\r\n");
        for (Map.Entry<String, List<StreamEntry>> r : results.entrySet())
        {
            sb.append("*2\r\n").append(Resp.bulkString(r.getKey()));
            List<StreamEntry> matched = r.getValue();
            sb.append("*").append(matched.size()).append("\r\n");
            for (StreamEntry entry : matched)
            {
                appendStreamEntry(sb, entry);
            }
        }
        return sb.toString();
    }

    private static void appendStreamEntry(StringBuilder sb, StreamEntry entry)
    {
        sb.append("*2\r\n").append(Resp.bulkString(entry.id));
        sb.append("*").append(entry.fields.size() * 2).append("\r\n");
        for (Map.Entry<String, String> f : entry.fields.entrySet())
        {
            sb.append(Resp.bulkString(f.getKey())).append(Resp.bulkString(f.getValue()));
        }
    }
}
