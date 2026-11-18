import java.io.*;
import java.net.*;
import java.util.*;
import java.util.concurrent.CopyOnWriteArrayList;
public class Main
{
    private static String masterReplId = "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb";
    private static volatile long masterReplOffset = 0;
    private static String role = "master";
    private static String masterHost = null;
    private static int masterPort = -1;
    private static final Set<String> WRITE_COMMANDS = Set.of("SET", "DEL", "INCR", "RPUSH", "LPUSH", "LPOP", "XADD");

    private static final Object waitLock = new Object();
    private static final List<ReplicaConnection> replicas = new CopyOnWriteArrayList<>();

    private static class ReplicaConnection
    {
        final OutputStream out;
        volatile long ackOffset = 0;

        ReplicaConnection(OutputStream out)
        {
            this.out = out;
        }

        synchronized void send(byte[] bytes) throws IOException
        {
            out.write(bytes);
            out.flush();
        }
    }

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

    private static void connectToMaster(int listeningPort)
    {
        try
        {
            Socket masterSocket = new Socket(masterHost, masterPort);
            OutputStream out = masterSocket.getOutputStream();
            InputStream in = masterSocket.getInputStream();

            List<List<String>> handshankCmds = List.of(
                                                   List.of("PING"),
                                                   List.of("REPLCONF", "listening-port", String.valueOf(listeningPort)),
                                                   List.of("REPLCONF", "capa", "psync2"),
                                                   List.of("PSYNC", "?", "-1")
                                               );

            for (List<String> cmd : handshankCmds)
            {
                String respCmd = Resp.stringArray(cmd);
                out.write(respCmd.getBytes());
                out.flush();
                Resp.readLine(in);
            }

            // Consume the RDB header + exact binary payload before reading propagated commands
            String rdbHeader = Resp.readLine(in);
            if (rdbHeader != null && rdbHeader.startsWith("$"))
            {
                int rdbLen = Integer.parseInt(rdbHeader.substring(1));
                in.readNBytes(rdbLen);
            }
            long offset = 0;
            List<String> cmdArgs;
            while ((cmdArgs = Resp.readRespArray(in)) != null)
            {
                if (cmdArgs.isEmpty()) continue;
                if ("REPLCONF".equalsIgnoreCase(cmdArgs.get(0))
                        && cmdArgs.size() >= 2
                        &&
                        "GETACK".equalsIgnoreCase(cmdArgs.get(1)))
                {
                    String ack =
                        Resp.stringArray(List.of("REPLCONF", "ACK",String.valueOf(offset)));
                    out.write(ack.getBytes());
                    out.flush();
                }
                else
                {
                    executeCommand(cmdArgs);
                }
                offset += Resp.stringArray(cmdArgs).getBytes().length;
            }
        }
        catch (IOException e)
        {
            System.out.println("Master connection exception: " + e.getMessage());
        }
    }

    private static void handleClient(Socket clientSocket)
    {
        ReplicaConnection replicaConn = null;
        try (clientSocket)
        {
            InputStream in = clientSocket.getInputStream();
            OutputStream out = clientSocket.getOutputStream();
            byte[] buffer = new byte[1024];
            int bytesRead;

            TransactionContext tx = new TransactionContext();
            while ((bytesRead = in.read(buffer)) != -1)
            {
                String request = new String(buffer, 0, bytesRead);
                List<String> args = parseArgs(request);
                if (args.isEmpty()) continue;

                String cmd = args.get(0).toUpperCase();
                if ("PSYNC".equals(cmd))
                {
                    sendFullResync(out);
                    replicaConn = new ReplicaConnection(out);
                    replicas.add(replicaConn);
                    continue;
                }

                // Replica ACKs arrive over the replication socket; never reply +OK back onto the stream
                if (replicaConn != null && "REPLCONF".equals(cmd)
                    && args.size() >= 3 && "ACK".equalsIgnoreCase(args.get(1)))
                {
                    replicaConn.ackOffset = Long.parseLong(args.get(2));
                    synchronized (waitLock)
                    {
                        waitLock.notifyAll();
                    }
                    continue;
                }

                String reply = tx.tryHandle(args, Main::executeCommand);
                if (reply == null)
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
        finally
        {
            if (replicaConn != null)
            {
                replicas.remove(replicaConn);
                synchronized (waitLock)
                {
                    waitLock.notifyAll();
                }
            }
        }
    }

    private static void sendFullResync(OutputStream out) throws IOException
    {
        String fullResync = Resp.simpleString("FULLRESYNC " + masterReplId + " " + masterReplOffset);
        out.write(fullResync.getBytes());

        byte[] rdbBytes = Base64.getDecoder().decode(
                              "UkVESVMwMDEx+glyZWRpcy12ZXIFNy4yLjD6CnJlZGlzLWJpdHPAQPoFY3RpbWXCbQi8ZfoIdXNlZC1tZW3CsMQQAPoIYW9mLWJhc2XAAP/wbjv+wP9aog=="
                          );
        out.write(("$" + rdbBytes.length + "\r\n").getBytes());
        out.write(rdbBytes);
        out.flush();
    }

    private static String executeCommand(List<String> args)
    {
        String cmd = args.get(0).toUpperCase();
        String reply = switch(cmd)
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
        case "WAIT" -> handleWait(args);

            default       -> Resp.error("unknown command '" + cmd + "'");
        };
        if ("master".equals(role) &&
                WRITE_COMMANDS.contains(cmd) && !reply.startsWith("-"))
        {
            propagate(args);
        }
        return reply;
    }

    private static void propagate(List<String> args)
    {
        byte[] bytes = Resp.stringArray(args).getBytes();
        masterReplOffset += bytes.length;
        broadcastToReplicas(bytes);
    }

    private static void broadcastToReplicas(byte[] bytes)
    {
        for (ReplicaConnection replica : replicas)
        {
            try
            {
                replica.send(bytes);
            }
            catch (IOException e)
            {
                replicas.remove(replica);
            }
        }
    }

    private static String handleWait(List<String> args)
    {
        int numReplicas = Integer.parseInt(args.get(1));
        long timeoutMs = Long.parseLong(args.get(2));
        long targetOffset = masterReplOffset;

        if (targetOffset == 0)
        {
            return Resp.integer(replicas.size());
        }

        int synced = countSyncedReplicas(targetOffset);
        if (synced >= numReplicas)
        {
            return Resp.integer(synced);
        }

        broadcastToReplicas(Resp.stringArray(List.of("REPLCONF", "GETACK", "*")).getBytes());

        long deadline = (timeoutMs <= 0) ? Long.MAX_VALUE : System.currentTimeMillis() + timeoutMs;
        synchronized (waitLock)
        {
            while (countSyncedReplicas(targetOffset) < numReplicas)
            {
                long remaining = deadline - System.currentTimeMillis();
                if (remaining <= 0)
                {
                    break;
                }
                try
                {
                    waitLock.wait(remaining);
                }
                catch (InterruptedException e)
                {
                    break;
                }
            }
        }
        return Resp.integer(countSyncedReplicas(targetOffset));
    }

    private static int countSyncedReplicas(long targetOffset)
    {
        int count = 0;
        for (ReplicaConnection replica : replicas)
        {
            if (replica.ackOffset >= targetOffset)
            {
                count++;
            }
        }
        return count;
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