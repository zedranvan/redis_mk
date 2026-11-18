import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

public class ServerConfig
{
    private static final Map<String, String>OPTIONS = new ConcurrentHashMap<>(Map.of(
                "dir", System.getProperty("user.dir"),
                "dbfilename", "",
                "appendonly", "no",
                "appenddirname", "appendonlydir",
                "appendfilename", "appendonly.aof",
                "appendfsync", "everysec"
            ));

    public static boolean has(String key)
    {
        return OPTIONS.containsKey(key.toLowerCase());
    }

    public static String get(String key)
    {
        return OPTIONS.getOrDefault(key.toLowerCase(), "");
    }

    public static void set(String key, String value)
    {
        OPTIONS.put(key.toLowerCase(), value);
    }

    public static String handleConfig(List<String> args)
    {
        if(args.size() >= 3 && "GET".equalsIgnoreCase(args.get(1)))
        {
            List<String> res = new ArrayList<>();
            for(int i = 2; i < args.size(); i++)
            {
                String param = args.get(i);
                String val = OPTIONS.get(param.toLowerCase());
                if(val != null)
                {
                    res.add(param);
                    res.add(val);
                }
            }
            return Resp.stringArray(res);
        }

        return Resp.error("unsupported CONFIG subcommand");

    }
}