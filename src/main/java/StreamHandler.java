import java.util.*;
import java.util.concurrent.CopyOnWriteArrayList;

import javax.swing.text.html.HTMLDocument.HTMLReader.BlockAction;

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

        if(timeA != timeB)
        {
            return Long.compare(timeA, timeB);
        }
        return Long.compare(seqA, seqB);
    }

    public static String normalizeStreamId(String id, boolean isStart)
    {
        if("-".equals(id)) return "0-0";
        if("+".equals(id)) return Long.MAX_VALUE + "-" + Long.MAX_VALUE;
        if(!id.contains("-"))
        {
            return isStart ? (id + "-0") : (id + "-" + Long.MAX_VALUE);
        }

        return id;
    }

    public static String xadd(List<String> args)
    {
        String streamKey = args.get(1);
        String id = args.get(2);
        List<StreamEntry> stream = Storage.streamStore.computeIfAbsent(streamKey, k -> new CopyOnWriteArrayList<>());

        StreamEntry lastEntry = stream.isEmpty() ? null : stream.get(stream.size() - 1);
        long lastTime = -1;
        long lastSeq = -1;
        if (lastEntry != null)
        {
            String[] lastParts = lastEntry.id.split("-");
            lastTime = Long.parseLong(lastParts[0]);
            lastSeq = Long.parseLong(lastParts[1]);
        }

        long time;
        long seq;

        if ("*".equals(id))
        {
            time = System.currentTimeMillis();
            seq = (lastEntry != null && time == lastTime) ? lastSeq + 1 : 0;
            id = time + "-" + seq;
        }
        else if (id.endsWith("-*"))
        {
            String[] idParts = id.split("-");
            time = Long.parseLong(idParts[0]);
            if (lastEntry != null && time < lastTime)
            {
                return Resp.error("The ID specified in XADD is equal or smaller than the target stream top item");
            }
            if (lastEntry != null && time == lastTime)
            {
                seq = lastSeq + 1;
            }
            else
            {
                seq = (time == 0) ? 1 : 0;
            }
            id = time + "-" + seq;
        }
        else
        {
            String[] idParts = id.split("-");
            time = Long.parseLong(idParts[0]);
            seq = Long.parseLong(idParts[1]);

            if (time == 0 && seq == 0)
            {
                return Resp.error("The ID specified in XADD must be greater than 0-0");
            }
            if (lastEntry != null && (time < lastTime || (time == lastTime && seq <= lastSeq)))
            {
                return Resp.error("The ID specified in XADD is equal or smaller than the target stream top item");
            }
        }
        Map<String, String> fields = new LinkedHashMap<>();
        for (int i = 3; i < args.size(); i += 2)
        {
            if (i + 1 < args.size())
            {
                fields.put(args.get(i), args.get(i + 1));
            }
        }
        stream.add(new StreamEntry(id, fields));
        return Resp.bulkString(id);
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
            if (compareStreamId(entry.id, startId) >= 0 && compareStreamId(entry.id,
                    endId) <= 0)
            {
                matched.add(entry);
            }
        }

        StringBuilder sb = new StringBuilder();
        sb.append("*").append(matched.size()).append("\r\n");
        for (StreamEntry entry : matched)
        {
            sb.append("*2\r\n").append(Resp.bulkString(entry.id));
            sb.append("*").append(entry.fields.size() * 2).append("\r\n");
            for (Map.Entry<String, String> f : entry.fields.entrySet())
            {
                sb.append(Resp.bulkString(f.getKey())).append(Resp.bulkString(f.getValue()));
            }
        }
        return sb.toString();
    }
    public static String xread(List<String> args)
    {
        int streamsIndex = -1;
        for (int i = 1; i < args.size(); i++)
        {
            if ("STREAMS".equalsIgnoreCase(args.get(i)))
            {
                streamsIndex = i;
                break;
            }
        }
        if (streamsIndex == -1) return Resp.error("syntax error");
        long blockTimeoutMs = -1;
        for(int i = 1; i < streamsIndex; i++)
        {
            if("Block".equalsIgnoreCase(args.get(i)) && i + 1 < streamsIndex)
            {
                blockTimeoutMs = Long.parseLong(args.get(i + 1));
                break;
            }
        }

        long deadline = (blockTimeoutMs == 0) ? Long.MAX_VALUE : (blockTimeoutMs > 0 ? System.currentTimeMillis() + blockTimeoutMs : 0);

        int rem = args.size() - (streamsIndex + 1);
        int numKeys = rem / 2;
        List<String> startIds = new ArrayList<>();
        for(int k = 0; k < numKeys; k++)
        {
            String streamKey = args.get(streamsIndex + 1 + k);
            String rawId = args.get(streamsIndex + 1 + numKeys + k);
            if("$".equals(rawId))
            {
                List<StreamEntry> stream = Storage.streamStore.get(streamKey);

                startIds.add((stream == null || stream.isEmpty()) ? "0-0" : stream.get(stream.size() - 1).id);
            }
            else
            {
                startIds.add(rawId);
            }
        }
        Map<String, List<StreamEntry>> results = new LinkedHashMap<>();
        while(true)
        {

            for (int k = 0; k < numKeys; k++)
            {
                String streamKey = args.get(streamsIndex + 1 + k);
                String startId = args.get(streamsIndex + 1 + numKeys + k);
                List<StreamEntry> stream = Storage.streamStore.get(streamKey);
                List<StreamEntry> matched = new ArrayList<>();

                if (stream != null)
                {
                    for (StreamEntry entry : stream)
                    {
                        if (compareStreamId(entry.id, startId) > 0)
                        {
                            matched.add(entry);
                        }
                    }
                }
                if (!matched.isEmpty())
                {
                    results.put(streamKey, matched);
                }
            }

            if (!results.isEmpty())
            {
                break;
            }
            if(blockTimeoutMs == -1 || System.currentTimeMillis() >= deadline)
            {
                break;
            }

            try
            {
                Thread.sleep(10);
            }
            catch(InterruptedException e)
            {
                break;
            }
        }

        if(results.isEmpty()) return Resp.nullArray();

        StringBuilder sb = new StringBuilder();
        sb.append("*").append(results.size()).append("\r\n");
        for (Map.Entry<String, List<StreamEntry>> r : results.entrySet())
        {
            sb.append("*2\r\n").append(Resp.bulkString(r.getKey()));
            List<StreamEntry> matched = r.getValue();
            sb.append("*").append(matched.size()).append("\r\n");
            for (StreamEntry entry : matched)
            {
                sb.append("*2\r\n").append(Resp.bulkString(entry.id));
                sb.append("*").append(entry.fields.size() * 2).append("\r\n");
                for (Map.Entry<String, String> f : entry.fields.entrySet())
                {
                    sb.append(Resp.bulkString(f.getKey())).append(Resp.bulkString(f.getValue()));
                }
            }
        }
        return sb.toString();
    }
}