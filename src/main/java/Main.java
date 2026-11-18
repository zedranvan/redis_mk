import java.io.*;
import java.net.*;
import java.util.*;

public class Main
{
    private static String masterReplId =  "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb";
    private static long masterReplOffset = 0;
    private static String role = "master";
    private static String masterHost = null;
    private static int masterPort =  -1;

    public static void main(String[] args)
    {
        int port = 6379;
        for(int i = 0; i < args.length; i++)
        {
            if("--port".equals(args[i]) && i + 1 < args.length)
            {
                port = Integer.parseInt(args[i + 1]);
            }
            else if("--replicaof".equals(args[i]) && i + 1 < args.length)
            {
                role = "slave";
                String[] parts = args[i + 1].split(" ");
                masterHost = parts[0];
                masterPort = Integer.parseInt(parts[1]);
            }
        }
        try (ServerSocket serverSocket = new ServerSocket(port))
        {
            serverSocket.setReuseAddress(true);

            if("slave".equals(role))
            {
                int listeningPort = port;
                new Thread(() -> connectToMaster(listeningPort)).start();
            }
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

    private  static void connectToMaster(int listeningPort)
    {
        try
        {
            Socket masterSocket = new Socket(masterHost, masterPort);
            OutputStream out = masterSocket.getOutputStream();
            BufferedReader in = new BufferedReader(new InputStreamReader(masterSocket.getInputStream()));

            List<List<String>>handshankCmds = List.of(List.of("PING"),
                                              List.of("REPLCONF", "listening-port", String.valueOf(listeningPort)),
                                              List.of("REPLCONF","capa", "psync2"),
                                              List.of("PSYNC","?","-1"));

            for(List<String>cmd : handshankCmds)
            {
                String respCmd = Resp.stringArray(cmd);
                out.write(respCmd.getBytes());
                out.flush();
                in.readLine();
            }
        }
        catch(IOException e)
        {
            System.out.println("Master connection exception: " + e.getMessage());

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

            boolean inTransaction = false;
            List<List<String>> queue = new ArrayList<>();

            Map<String, Long> watchedVersions = new HashMap<>();
            while ((bytesRead = in.read(buffer)) != -1)
            {
                String request = new String(buffer, 0, bytesRead);
                List<String> args = parseArgs(request);
                if (args.isEmpty()) continue;

                String cmd = args.get(0).toUpperCase();
                String reply;

                if ("MULTI".equals(cmd))
                {
                    if (inTransaction)
                    {
                        reply = Resp.error("MULTI calls can not be nested");
                    }
                    else
                    {
                        inTransaction = true;
                        queue.clear();
                        reply = Resp.simpleString("OK");
                    }
                }
                else if ("EXEC".equals(cmd))
                {
                    if (!inTransaction)
                    {
                        reply = Resp.error("EXEC without MULTI");
                    }
                    else
                    {
                        inTransaction = false;

                        boolean isDirty = false;
                        for(Map.Entry<String, Long> entry : watchedVersions.entrySet())
                        {
                            if(Storage.getVersion(entry.getKey()) != entry.getValue())
                            {
                                isDirty = true;
                                break;
                            }
                        }
                        if(isDirty)
                        {
                            queue.clear();
                            watchedVersions.clear();
                            reply = Resp.nullArray();
                        }
                        else
                        {
                            StringBuilder sb = new StringBuilder();
                            sb.append("*").append(queue.size()).append("\r\n");
                            for (List<String> queuedArgs : queue)
                            {
                                sb.append(executeCommand(queuedArgs));
                            }
                            queue.clear();
                            watchedVersions.clear();
                            reply = sb.toString();
                        }
                    }
                }
                else if ("DISCARD".equals(cmd))
                {
                    if (!inTransaction)
                    {
                        reply = Resp.error("DISCARD without MULTI");
                    }
                    else
                    {
                        inTransaction = false;
                        queue.clear();
                        watchedVersions.clear();
                        reply = Resp.simpleString("OK");
                    }
                }
                else if("WATCH".equals(cmd))
                {
                    if(inTransaction)
                    {
                        reply = Resp.error("WATCH inside MULTI is not allowed");
                    }
                    else
                    {
                        for(int i = 1; i < args.size(); i++)
                        {
                            String key = args.get(i);
                            watchedVersions.put(key, Storage.getVersion(key));

                        }
                        reply = Resp.simpleString("OK");
                    }
                }
                else if (inTransaction)
                {
                    queue.add(args);
                    reply = Resp.simpleString("QUEUED");

                }
                else if("UNWATCH".equals(cmd))
                {
                    watchedVersions.clear();
                    reply = Resp.simpleString("OK");
                }
                else
                {
                    reply = executeCommand(args);
                }

                out.write(reply.getBytes());
                out.flush();
            }
        }
        catch (IOException e)
        {
            System.out.println("Client handler exception: " + e.getMessage());
        }
    }

    private static String executeCommand(List<String> args)
    {
        String cmd = args.get(0).toUpperCase();
        return switch (cmd)
        {
        case "PING"   -> Resp.simpleString("PONG");
        case "ECHO"   -> Resp.bulkString(args.get(1));
        case "SET"    -> StringHandler.set(args);
        case "GET"    -> StringHandler.get(args);
        case "TYPE"   -> StringHandler.type(args);
        case "INCR"   -> StringHandler.incr(args);
        case "RPUSH"  -> ListHandler.rpush(args);
        case "LPUSH"  -> ListHandler.lpush(args);
        case "LLEN"   -> ListHandler.llen(args);
        case "LRANGE" -> ListHandler.lrange(args);
        case "LPOP"   -> ListHandler.lpop(args);
        case "BLPOP"  -> ListHandler.blpop(args);
        case "XADD"   -> StreamHandler.xadd(args);
        case "XRANGE" -> StreamHandler.xrange(args);
        case "XREAD"  -> StreamHandler.xread(args);
        case "WATCH" -> Resp.simpleString("OK");
        case "UNWATCH" -> Resp.simpleString("OK");
        case "INFO" -> handleInfo(args);
        case "REPLCONF" -> Resp.simpleString("OK");
        case "PSYNC" -> Resp.simpleString("FULLRESYNC " + masterReplId + " " +masterReplOffset);

            default       -> Resp.error("unknown command '" + cmd + "'");
        };
    }
    private static String handleInfo(List<String> args)
    {
        if(args.size() == 1 || "replication".equalsIgnoreCase(args.get(1)))
        {
            String info = "role:" + role + "\r\n"
                          + "master_replid:" + masterReplId + "\r\n"
                          + "master_repl_offset:" + masterReplOffset;
            return Resp.bulkString(info);
        }

        return Resp.bulkString("");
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