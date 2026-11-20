import java.io.*;
import java.net.Socket;
import java.util.*;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;

/**
 * Manages master/replica state, replica handshake, command propagation, ACKs, and WAIT.
 */
public class ReplicationManager
{
    private static final String MASTER_REPL_ID = "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb";
    private static final String EMPTY_RDB_BASE64 =
        "UkVESVMwMDEx+glyZWRpcy12ZXIFNy4yLjD6CnJlZGlzLWJpdHPAQPoFY3RpbWXCbQi8ZfoIdXNlZC1tZW3CsMQQAPoIYW9mLWJhc2XAAP/wbjv+wP9aog==";
    public static final Set<String> WRITE_COMMANDS = Set.of(
        "SET", "DEL", "INCR", "RPUSH", "LPUSH", "LPOP", "XADD",
        "ZADD", "ZREM", "SETBIT", "BITOP", "GEOADD"
    );

    private static volatile long masterReplOffset = 0;
    private static String role = "master";
    private static String masterHost = null;
    private static int masterPort = -1;

    private static final Object waitLock = new Object();
    private static final List<ReplicaConnection> replicas = new CopyOnWriteArrayList<>();

    public static class ReplicaConnection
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

    public static void configureReplica(String hostAndPort)
    {
        role = "slave";
        String[] parts = hostAndPort.split(" ");
        masterHost = parts[0];
        masterPort = Integer.parseInt(parts[1]);
    }

    public static void startHandshakeIfReplica(int listeningPort, Function<List<String>, String> executor)
    {
        if (!"slave".equals(role)) return;
        new Thread(() -> connectToMaster(listeningPort, executor)).start();
    }

    private static void connectToMaster(int listeningPort, Function<List<String>, String> executor)
    {
        try
        {
            Socket masterSocket = new Socket(masterHost, masterPort);
            OutputStream out = masterSocket.getOutputStream();
            InputStream in = masterSocket.getInputStream();

            performHandshake(in, out, listeningPort);
            skipRdbSnapshot(in);
            processMasterStream(in, out, executor);
        }
        catch (IOException e)
        {
            System.out.println("Master connection exception: " + e.getMessage());
        }
    }

    private static void performHandshake(InputStream in, OutputStream out, int listeningPort) throws IOException
    {
        List<List<String>> cmds = List.of(
            List.of("PING"),
            List.of("REPLCONF", "listening-port", String.valueOf(listeningPort)),
            List.of("REPLCONF", "capa", "psync2"),
            List.of("PSYNC", "?", "-1")
        );
        for (List<String> cmd : cmds)
        {
            out.write(Resp.stringArray(cmd).getBytes(java.nio.charset.StandardCharsets.ISO_8859_1));
            out.flush();
            Resp.readLine(in);
        }
    }

    private static void skipRdbSnapshot(InputStream in) throws IOException
    {
        String rdbHeader = Resp.readLine(in);
        if (rdbHeader != null && rdbHeader.startsWith("$"))
        {
            int rdbLen = Integer.parseInt(rdbHeader.substring(1));
            in.readNBytes(rdbLen);
        }
    }

    private static void processMasterStream(
            InputStream in, OutputStream out, Function<List<String>, String> executor) throws IOException
    {
        long offset = 0;
        List<String> cmdArgs;
        while ((cmdArgs = Resp.readRespArray(in)) != null)
        {
            if (cmdArgs.isEmpty()) continue;

            if (isGetAck(cmdArgs))
            {
                String ack = Resp.stringArray(List.of("REPLCONF", "ACK", String.valueOf(offset)));
                out.write(ack.getBytes(java.nio.charset.StandardCharsets.ISO_8859_1));
                out.flush();
            }
            else
            {
                executor.apply(cmdArgs);
            }
            // Count bytes after handling so GETACK reports only bytes processed prior to itself
            offset += Resp.stringArray(cmdArgs).getBytes(java.nio.charset.StandardCharsets.ISO_8859_1).length;
        }
    }

    private static boolean isGetAck(List<String> args)
    {
        return "REPLCONF".equalsIgnoreCase(args.get(0))
            && args.size() >= 2
            && "GETACK".equalsIgnoreCase(args.get(1));
    }

    public static ReplicaConnection acceptReplica(OutputStream out) throws IOException
    {
        String fullResync = Resp.simpleString("FULLRESYNC " + MASTER_REPL_ID + " " + masterReplOffset);
        out.write(fullResync.getBytes(java.nio.charset.StandardCharsets.ISO_8859_1));

        byte[] rdbBytes = Base64.getDecoder().decode(EMPTY_RDB_BASE64);
        out.write(("$" + rdbBytes.length + "\r\n").getBytes(java.nio.charset.StandardCharsets.ISO_8859_1));
        out.write(rdbBytes);
        out.flush();

        ReplicaConnection replica = new ReplicaConnection(out);
        replicas.add(replica);
        return replica;
    }

    public static boolean tryHandleAck(ReplicaConnection replica, List<String> args)
    {
        if (replica == null || args.size() < 3) return false;
        if (!"REPLCONF".equalsIgnoreCase(args.get(0)) || !"ACK".equalsIgnoreCase(args.get(1)))
        {
            return false;
        }

        replica.ackOffset = Long.parseLong(args.get(2));
        synchronized (waitLock)
        {
            waitLock.notifyAll();
        }
        return true;
    }

    public static void removeReplica(ReplicaConnection replica)
    {
        if (replica == null) return;
        replicas.remove(replica);
        synchronized (waitLock)
        {
            waitLock.notifyAll();
        }
    }

    public static void propagateIfMaster(String cmd, List<String> args, String reply)
    {
        if (!"master".equals(role) || !WRITE_COMMANDS.contains(cmd) || reply.startsWith("-"))
        {
            return;
        }
        byte[] bytes = Resp.stringArray(args).getBytes(java.nio.charset.StandardCharsets.ISO_8859_1);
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

    public static String info(List<String> args)
    {
        if (args.size() == 1 || "replication".equalsIgnoreCase(args.get(1)))
        {
            String info = "role:" + role + "\r\n"
                        + "master_replid:" + MASTER_REPL_ID + "\r\n"
                        + "master_repl_offset:" + masterReplOffset;
            return Resp.bulkString(info);
        }
        return Resp.bulkString("");
    }

    public static String waitReplicas(List<String> args)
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

        broadcastToReplicas(Resp.stringArray(List.of("REPLCONF", "GETACK", "*")).getBytes(java.nio.charset.StandardCharsets.ISO_8859_1));

        long deadline = (timeoutMs <= 0) ? Long.MAX_VALUE : System.currentTimeMillis() + timeoutMs;
        synchronized (waitLock)
        {
            while (countSyncedReplicas(targetOffset) < numReplicas)
            {
                long remaining = deadline - System.currentTimeMillis();
                if (remaining <= 0) break;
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
            if (replica.ackOffset >= targetOffset) count++;
        }
        return count;
    }
}
