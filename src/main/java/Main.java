import java.io.IOException;
import java.net.ServerSocket;
import java.io.OutputStream;
import java.io.InputStream;
import java.net.Socket;
import java.util.Map;
import java.util.List;
import java.util.ArrayList;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.LinkedHashMap;

public class Main
{

    static class StreamEntry
    {
        String id;
        Map<String, String> fields;
        StreamEntry(String id, Map<String, String>fields)
        {
            this.id = id;
            this.fields = fields;
        }
    }


    private static final Map<String, String> store = new ConcurrentHashMap<>();
    private static final Map<String, Long> expiryStore = new ConcurrentHashMap<>();
    private static final Map<String, List<String>> listStore = new ConcurrentHashMap<>();
    private static final Map<String, List<StreamEntry>> streamStore = new ConcurrentHashMap<>();

    private static int compareStreamId(String idA, String idB)
    {
        String[] partsA = idA.split("-");
        String[] partsB = idB.split("-");
        long timeA = Long.parseLong(partsA[0]);
        long seqA = Long.parseLong(partsA[1]);
        long timeB = Long.parseLong(partsB[0]);
        long seqB = Long.parseLong(partsB[1]);

        if(timeA != timeB)
        {
            return Long.compare(timeA,timeB);
        }

        return Long.compare(seqA,seqB);
      }

        private static String normalizeStreamId(String id, boolean isStart)
        {
            if("-".equals(id)) return "0-0";
            if("+".equals(id)) return Long.MAX_VALUE + "-" + Long.MAX_VALUE;
            if (!id.contains("-"))
            {
                return isStart ? (id + "-0") : (id + "-" + Long.MAX_VALUE);

            }
            return id;
        }
    
    public static void main(String[] args)
    {
        //端口设置为6379
        int port = 6379;

        try (ServerSocket serverSocket = new ServerSocket(port))
        {
            serverSocket.setReuseAddress(true);

            while(true)
            {
                Socket clientSocket = serverSocket.accept();

                new Thread(() -> handleClient(clientSocket)).start();
            }
        }
        catch(IOException e)
        {
            System.out.println("Server exception:" + e.getMessage());
        }
    }

    private static void handleClient(Socket clientSocket)
    {
        try(clientSocket)
        {
            InputStream in = clientSocket.getInputStream();
            OutputStream out = clientSocket.getOutputStream();
            byte[] buffer = new byte[1024];
            int bytesRead;

            while((bytesRead = in.read(buffer)) != -1)
            {
                String request = new String(buffer, 0, bytesRead);
                List<String> args = parseArgs(request);
                if(args.isEmpty()) continue;


                String cmd = args.get(0).toUpperCase();
                String reply = switch(cmd)
                {
                case "PING" -> "+PONG\r\n";
                case "ECHO" -> bulkString(args.get(1));
                case "SET"  ->
                    {
                        String key = args.get(1);
                        String val = args.get(2);
                        store.put(key, val);

                        if(args.size() >= 5 && "PX".equalsIgnoreCase(args.get(3)))
                {
                    long durationMs = Long.parseLong(args.get(4));
                        long deathTime = System.currentTimeMillis() + durationMs;
                        expiryStore.put(key, deathTime);
                    }
                    else
                    {
                        expiryStore.remove(key);
                    }
                yield "+OK\r\n";
                }
                case "GET"  ->
                    {
                        String key = args.get(1);
                        Long deathTime = expiryStore.get(key);

                        if(deathTime != null && System.currentTimeMillis() > deathTime)
                {
                    store.remove(key);
                        expiryStore.remove(key);
                        yield "$-1\r\n";
                    }

                yield bulkString(store.get(key));
                }

                case "RPUSH" ->
                    {
                        String key = args.get(1);
                        List<String> list = listStore.computeIfAbsent(key, k -> new CopyOnWriteArrayList<>());

                        for(int i = 2; i < args.size(); i++)
                {
                    list.add(args.get(i));
                    }
                yield ":" + list.size() + "\r\n";
                }

                case "LRANGE" ->
                    {
                        String key = args.get(1);
                        int start = Integer.parseInt(args.get(2));
                        int stop = Integer.parseInt(args.get(3));

                        List<String> list = listStore.get(key);
                        if(list == null || list.isEmpty())
                {
                    yield "*0\r\n";
                }

            int size = list.size();

                       // 1. 处理负索引：负数转正数，start 最低兜底到 0
                       if (start < 0)
            {
                start = Math.max(0, size + start);
                }
                if (stop < 0)
            {
                stop = size + stop;
            }

            // 2. 右边界截断：stop 最大不超过最后一个元素下标
            if (stop >= size)
            {
                stop = size - 1;
            }

            // 3. 越界检查：start 超出 或 start > stop，返回空数组
            if (start >= size || start > stop)
            {
                yield "*0\r\n";
            }

            int count = stop - start + 1;
                        StringBuilder sb = new StringBuilder();

                        sb.append("*").append(count).append("\r\n");

                        for(int i = start; i <= stop; i++)
            {
                String item = list.get(i);
                    sb.append("$").append(item.getBytes().length).append("\r\n").append(item).append("\r\n");
                }
                yield sb.toString();

                }

                case "LPUSH" ->
                    {
                        String key = args.get(1);
                        List<String> list = listStore.computeIfAbsent(key, k-> new CopyOnWriteArrayList<>());

                        for (int i = 2; i < args.size(); i++ )
                {
                    list.add(0, args.get(i));
                    }
                yield ":" + list.size() + "\r\n";
                }

                case "LLEN" ->
                    {
                        String key = args.get(1);
                        List<String> list = listStore.get(key);
                        int len = (list == null) ? 0 : list.size();
                        yield ":" + len + "\r\n";
                    }

                    case "LPOP" ->
                        {
                            String key = args.get(1);
                            List<String> list = listStore.get(key);
                            if (list == null || list.isEmpty())
                    {
                        yield "$-1\r\n";
                    }

            // 1. 没带 count 参数时：单元素弹出，返回 Bulk String
            if (args.size() == 2)
            {
                String first = list.remove(0);
                    yield bulkString(first);
                }

                // 2. 带了 count 参数时：多元素弹出，返回 RESP Array
                int count = Integer.parseInt(args.get(2));
                            int actualCount = Math.min(count, list.size());

                            StringBuilder sb = new StringBuilder();
                            sb.append("*").append(actualCount).append("\r\n");
                            for (int i = 0; i < actualCount; i++)
            {
                String item = list.remove(0);
                    sb.append("$").append(item.getBytes().length).append("\r\n").append(item).append("\r\n");
                }
                yield sb.toString();
                }
                case "BLPOP" ->
                    {
                        String key = args.get(1);

                        double timeoutSec = Double.parseDouble(args.get(2));
                        long timeoutMs = (long)(timeoutSec * 1000);
                        long deadLine = (timeoutMs == 0) ? Long.MAX_VALUE : System.currentTimeMillis() +  timeoutMs;

                        String poppedItem = null;

                        while(System.currentTimeMillis() <= deadLine)
                {
                    List<String> list = listStore.get(key);
                        if(list != null && !list.isEmpty())
                        {
                            poppedItem = list.remove(0);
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

                if(poppedItem != null)
            {
                StringBuilder sb = new StringBuilder();
                    sb.append("*2\r\n");
                    sb.append("$").append(key.getBytes().length).append("\r\n").append(key).append("\r\n");
                    sb.append("$").append(poppedItem.getBytes().length).append("\r\n").append(poppedItem).append("\r\n");
                    yield sb.toString();
                }
                else
                {
                    yield "*-1\r\n";
                }
                }
                case "TYPE" ->
                    {
                        String key = args.get(1);

                        Long deathTime = expiryStore.get(key);
                        if(deathTime != null && System.currentTimeMillis() > deathTime)
                {
                    store.remove(key);
                        expiryStore.remove(key);
                    }


                if(store.containsKey(key))
            {
                yield "+string\r\n";
            }

            if(streamStore.containsKey(key))
            {
                yield "+stream\r\n";
            }

            List<String> list = listStore.get(key);
                                if(list != null && !list.isEmpty())
            {
                yield "+list\r\n";
            }

            yield "+none\r\n";
            }


            case "XADD" ->
                {
                    String streamKey = args.get(1);
                    String id = args.get(2);

                    List<StreamEntry> stream = streamStore.computeIfAbsent(streamKey, k -> new CopyOnWriteArrayList<>());

                    StreamEntry lastEntry = stream.isEmpty() ? null : stream.get(stream.size() - 1);
                    long lastTime = -1;
                    long lastSeq = -1;
                    if(lastEntry != null)
                {
                    String[] lastParts = lastEntry.id.split("-");
                        lastTime = Long.parseLong(lastParts[0]);
                        lastSeq = Long.parseLong(lastParts[1]);
                    }

                long time;
                long seq;

                if("*".equals(id))
            {
                time = System.currentTimeMillis();
                    if(lastEntry != null && time == lastTime)
                    {
                        seq = lastSeq + 1;
                    }
                    else
                    {
                        seq = 0;
                    }
                    id = time + "-" + seq;
                }

                else if(id.endsWith("-*"))
            {
                String[] idParts = id.split("-");
                    time = Long.parseLong(idParts[0]);

                    if(lastEntry != null && time < lastTime)
                    {
                        yield "-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n";
                    }

                    if(lastEntry != null && time == lastTime)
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

                    if(time == 0 && seq == 0)
                    {
                        yield "-ERR The ID specified in XADD must be greater than 0-0\r\n";
                    }

                    if(lastEntry != null )
                    {
                        if(time < lastTime || (time == lastTime && seq <= lastSeq))
                        {
                            yield "-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n";
                        }
                    }
                }


                Map<String, String> fields = new LinkedHashMap<> ();
                for(int i = 3; i < args.size(); i += 2)
            {
                if(i + 1 < args.size())
                    {
                        fields.put(args.get(i), args.get(i + 1));
                    }

                }

                stream.add(new StreamEntry(id, fields));
                yield bulkString(id);
                }

                case "XRANGE" ->
                    {
                        String streamKey = args.get(1);
                        String startId = normalizeStreamId(args.get(2),true);
                        String endId = normalizeStreamId(args.get(3),false);

                        List<StreamEntry> stream = streamStore.get(streamKey);
                        if(stream == null || stream.isEmpty())
                {
                    yield "*0\r\n";
                }

            List<StreamEntry> matched =  new ArrayList<>();
            for(StreamEntry entry : stream)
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
                sb.append("*2\r\n");
                    sb.append(bulkString(entry.id));

                    sb.append("*").append(entry.fields.size() * 2).append("\r\n");
                                          for(Map.Entry<String, String> f : entry.fields.entrySet())
                {
                    sb.append(bulkString(f.getKey()));
                        sb.append(bulkString(f.getValue()));
                    }
                }
                yield sb.toString();
                                         }
                    default -> "-ERR unknown command '" + cmd + "'\r\n";
                };

                out.write(reply.getBytes());
                out.flush();
            }
        }
        catch(IOException e)
        {
            System.out.println("Client handler exception: " + e.getMessage());
        }

    }

    private static List<String> parseArgs(String request)
    {
        List<String> tokens = new ArrayList<>();
        String[] lines = request.split("\r\n");
        for(int i = 0; i < lines.length; i++)
        {
            if(lines[i].startsWith("$") && i + 1 < lines.length)
            {
                tokens.add(lines[i + 1]);
            }
        }
        return tokens;
    }

    private static String bulkString(String val)
    {
        if(val == null) return "$-1\r\n";
        return "$" + val.getBytes().length + "\r\n" + val + "\r\n";
    }
}

