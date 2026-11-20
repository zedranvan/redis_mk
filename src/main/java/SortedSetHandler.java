import java.math.BigDecimal;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Implements Redis Sorted Set commands: ZADD, ZRANK, ZRANGE, ZCARD, ZSCORE, ZREM.
 */
public class SortedSetHandler
{
    public static String zadd(List<String> args)
    {
        String key = args.get(1);
        Map<String, Double> zset = Storage.zsetStore.computeIfAbsent(key, k -> new ConcurrentHashMap<>());

        int added = 0;
        for (int i = 2; i + 1 < args.size(); i += 2)
        {
            double score = Double.parseDouble(args.get(i));
            String member = args.get(i + 1);
            if (zset.put(member, score) == null)
            {
                added++;
            }
        }
        Storage.touchKey(key);
        return Resp.integer(added);
    }

    public static int addMember(String key, double score, String member)
    {
        Map<String, Double> zset = Storage.zsetStore.computeIfAbsent(key, k -> new ConcurrentHashMap<>());
        boolean isNew = (zset.put(member, score) == null);
        Storage.touchKey(key);
        return isNew ? 1 : 0;
    }

    public static String zrank(List<String> args)
    {
        String key = args.get(1);
        String member = args.get(2);
        Map<String, Double> zset = Storage.zsetStore.get(key);
        if (zset == null || !zset.containsKey(member))
        {
            return Resp.bulkString(null);
        }

        List<Map.Entry<String, Double>> sorted = getSortedEntries(zset);
        for (int i = 0; i < sorted.size(); i++)
        {
            if (sorted.get(i).getKey().equals(member))
            {
                return Resp.integer(i);
            }
        }
        return Resp.bulkString(null);
    }

    public static String zrange(List<String> args)
    {
        String key = args.get(1);
        int start = Integer.parseInt(args.get(2));
        int stop = Integer.parseInt(args.get(3));

        Map<String, Double> zset = Storage.zsetStore.get(key);
        if (zset == null || zset.isEmpty())
        {
            return "*0\r\n";
        }

        List<Map.Entry<String, Double>> sorted = getSortedEntries(zset);
        int size = sorted.size();
        if (start < 0) start = Math.max(0, size + start);
        if (stop < 0) stop = size + stop;
        if (stop >= size) stop = size - 1;
        if (start >= size || start > stop || stop < 0)
        {
            return "*0\r\n";
        }

        List<String> members = new ArrayList<>(stop - start + 1);
        for (int i = start; i <= stop; i++)
        {
            members.add(sorted.get(i).getKey());
        }
        return Resp.stringArray(members);
    }

    public static String zcard(List<String> args)
    {
        String key = args.get(1);
        Map<String, Double> zset = Storage.zsetStore.get(key);
        return Resp.integer(zset == null ? 0 : zset.size());
    }

    public static String zscore(List<String> args)
    {
        String key = args.get(1);
        String member = args.get(2);
        Map<String, Double> zset = Storage.zsetStore.get(key);
        if (zset == null)
        {
            return Resp.bulkString(null);
        }
        Double score = zset.get(member);
        if (score == null)
        {
            return Resp.bulkString(null);
        }
        return Resp.bulkString(formatScore(score));
    }

    public static String zrem(List<String> args)
    {
        String key = args.get(1);
        Map<String, Double> zset = Storage.zsetStore.get(key);
        if (zset == null)
        {
            return Resp.integer(0);
        }

        int removed = 0;
        for (int i = 2; i < args.size(); i++)
        {
            if (zset.remove(args.get(i)) != null)
            {
                removed++;
            }
        }
        if (removed > 0)
        {
            Storage.touchKey(key);
        }
        return Resp.integer(removed);
    }

    public static List<Map.Entry<String, Double>> getSortedEntries(Map<String, Double> zset)
    {
        List<Map.Entry<String, Double>> entries = new ArrayList<>(zset.entrySet());
        entries.sort((a, b) -> {
            int cmp = Double.compare(a.getValue(), b.getValue());
            return (cmp != 0) ? cmp : a.getKey().compareTo(b.getKey());
        });
        return entries;
    }

    private static String formatScore(double score)
    {
        if (score == (long) score)
        {
            return Long.toString((long) score);
        }
        return BigDecimal.valueOf(score).stripTrailingZeros().toPlainString();
    }
}
