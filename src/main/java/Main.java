import java.io.*;
import java.net.*;
import java.util.*;

public class Main
{
    public static void main(String[] args)
    {
        int port = 6379;
        try (ServerSocket serverSocket = new ServerSocket(port))
        {
            serverSocket.setReuseAddress(true);
            while (true)
            {
                Socket clientSocket = serverSocket.accept();
                new Thread(() -> handleClient(clientSocket)).start();
            }
        }
        catch (IOException e)
        {
            System.out.println("Server exception: " + e.getMessage());
        }
    }

    private static void handleClient(Socket clientSocket)
    {
        try (clientSocket)
        {
            InputStream in = clientSocket.getInputStream();
            OutputStream out = clientSocket.getOutputStream();
            byte[] buffer = new byte[1024];
            int bytesRead;

            while ((bytesRead = in.read(buffer)) != -1)
            {
                String request = new String(buffer, 0, bytesRead);
                List<String> args = parseArgs(request);
                if (args.isEmpty()) continue;

                String cmd = args.get(0).toUpperCase();

                // 核心路由分发：就像点菜单一样简单
                String reply = switch (cmd)
                {
                case "PING"   -> Resp.simpleString("PONG");
                case "ECHO"   -> Resp.bulkString(args.get(1));
                case "SET"    -> StringHandler.set(args);
                case "GET"    -> StringHandler.get(args);
                case "TYPE"   -> StringHandler.type(args);
                case "INCR" -> StringHandler.incr(args);
                case "RPUSH"  -> ListHandler.rpush(args);
                case "LPUSH"  -> ListHandler.lpush(args);
                case "LLEN"   -> ListHandler.llen(args);
                case "LRANGE" -> ListHandler.   lrange(args);
                case "LPOP"   -> ListHandler.lpop(args);
                case "BLPOP"  -> ListHandler.blpop(args);
                case "XADD"   -> StreamHandler.xadd(args);
                case "XRANGE" -> StreamHandler.xrange(args);
                case "XREAD"  -> StreamHandler.xread(args);
                case "MULTI" -> Resp.simpleString("OK");
                    default       -> Resp.error("unknown command '" + cmd + "'");
                };

                out.write(reply.getBytes());
                out.flush();
            }
        }
        catch (IOException e)
        {
            System.out.println("Client handler exception: " + e.getMessage());
        }
    }

    private static List<String> parseArgs(String request)
    {
        List<String> tokens = new ArrayList<>();
        String[] lines = request.split("\r\n");
        for (int i = 0; i < lines.length; i++)
        {
            if (lines[i].startsWith("$") && i + 1 < lines.length)
            {
                tokens.add(lines[i + 1]);
            }
        }
        return tokens;
    }
}