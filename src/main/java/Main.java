import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.function.Function;

public class Main
{
    private static final Map<String, Function<List<String>, String>> COMMANDS = Map.ofEntries(
                Map.entry("PING",      args -> Resp.simpleString("PONG")),
                Map.entry("ECHO",      args -> Resp.bulkString(args.get(1))),
                Map.entry("SET",       StringHandler::set),
                Map.entry("GET",       StringHandler::get),
                Map.entry("TYPE",      StringHandler::type),
                Map.entry("INCR",      StringHandler::incr),
                Map.entry("STRLEN",    StringHandler::strlen),
                Map.entry("RPUSH",     ListHandler::rpush),
                Map.entry("LPUSH",     ListHandler::lpush),
                Map.entry("LLEN",      ListHandler::llen),
                Map.entry("LRANGE",    ListHandler::lrange),
                Map.entry("LPOP",      ListHandler::lpop),
                Map.entry("BLPOP",     ListHandler::blpop),
                Map.entry("XADD",      StreamHandler::xadd),
                Map.entry("XRANGE",    StreamHandler::xrange),
                Map.entry("XREAD",     StreamHandler::xread),
                Map.entry("WATCH",     args -> Resp.simpleString("OK")),
                Map.entry("UNWATCH",   args -> Resp.simpleString("OK")),
                Map.entry("INFO",      ReplicationManager::info),
                Map.entry("REPLCONF",  args -> Resp.simpleString("OK")),
                Map.entry("WAIT",      ReplicationManager::waitReplicas),
                Map.entry("CONFIG",    ServerConfig::handleConfig),
                Map.entry("KEYS",      RdbHandler::handleKeys),
                Map.entry("PUBLISH",   PubSubManager::publish),
                Map.entry("ZADD",      SortedSetHandler::zadd),
                Map.entry("ZRANK",     SortedSetHandler::zrank),
                Map.entry("ZRANGE",    SortedSetHandler::zrange),
                Map.entry("ZCARD",     SortedSetHandler::zcard),
                Map.entry("ZSCORE",    SortedSetHandler::zscore),
                Map.entry("ZREM",      SortedSetHandler::zrem),
                Map.entry("SETBIT",    BitmapHandler::setbit),
                Map.entry("GETBIT",    BitmapHandler::getbit),
                Map.entry("BITCOUNT",  BitmapHandler::bitcount),
                Map.entry("BITOP",     BitmapHandler::bitop),
                Map.entry("GEOADD",    GeoHandler::geoadd),
                Map.entry("GEOPOS",    GeoHandler::geopos),
                Map.entry("GEODIST",   GeoHandler::geodist),
                Map.entry("GEOSEARCH", GeoHandler::geosearch),
                Map.entry("ACL",       AclManager::handleAcl)
            );

    public static void main(String[] args)
    {
        int port = parsePort(args);
        RdbHandler.load();
        AofManager.init(Main::executeLocal);
        try (ServerSocket serverSocket = new ServerSocket(port))
        {
            serverSocket.setReuseAddress(true);
            ReplicationManager.startHandshakeIfReplica(port, Main::executeCommand);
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

    private static int parsePort(String[] args)
    {
        int port = 6379;
        for (int i = 0; i + 1 < args.length; i++)
        {
            if ("--port".equals(args[i]))
            {
                port = Integer.parseInt(args[i + 1]);
            }
            else if ("--replicaof".equals(args[i]))
            {
                ReplicationManager.configureReplica(args[i + 1]);
            }
            else if (args[i].startsWith("--") && ServerConfig.has(args[i].substring(2)))
            {
                ServerConfig.set(args[i].substring(2), args[i + 1]);
            }
        }
        return port;
    }

    private static void handleClient(Socket clientSocket)
    {
        ReplicationManager.ReplicaConnection replicaConn = null;
        OutputStream out = null;
        Set<String> subscribedChannels = new HashSet<>();
        boolean authenticated = AclManager.isNoPass();
        try (clientSocket)
        {
            InputStream in = clientSocket.getInputStream();
            out = clientSocket.getOutputStream();
            TransactionContext tx = new TransactionContext();

            List<String> args;
            while ((args = Resp.readRespArray(in)) != null)
            {
                if (args.isEmpty()) continue;

                String cmd = args.get(0).toUpperCase();
                if ("AUTH".equals(cmd))
                {
                    boolean ok = AclManager.authenticate(args);
                    if (ok) authenticated = true;
                    String authReply = ok ? Resp.simpleString("OK") : AclManager.wrongPassReply();
                    out.write(authReply.getBytes(StandardCharsets.ISO_8859_1));
                    out.flush();
                    continue;
                }
                if (!authenticated)
                {
                    out.write(AclManager.noAuthReply().getBytes(StandardCharsets.ISO_8859_1));
                    out.flush();
                    continue;
                }
                if ("PSYNC".equals(cmd))
                {
                    replicaConn = ReplicationManager.acceptReplica(out);
                    continue;
                }
                String pubSubReply = PubSubManager.tryHandle(args, out, subscribedChannels);
                if (pubSubReply != null)
                {
                    out.write(pubSubReply.getBytes(StandardCharsets.ISO_8859_1));
                    out.flush();
                    continue;
                }
                if (ReplicationManager.tryHandleAck(replicaConn, args))
                {
                    continue;
                }

                String reply = tx.tryHandle(args, Main::executeCommand);
                if (reply == null)
                {
                    reply = executeCommand(args);
                }

                out.write(reply.getBytes(StandardCharsets.ISO_8859_1));
                out.flush();
            }
        }
        catch (IOException e)
        {
            System.out.println("Client handler exception: " + e.getMessage());
        }
        finally
        {
            ReplicationManager.removeReplica(replicaConn);
            if (out != null)
            {
                PubSubManager.cleanup(out, subscribedChannels);
            }
        }
    }

    private static String executeLocal(List<String> args)
    {
        String cmd = args.get(0).toUpperCase();
        Function<List<String>, String> handler = COMMANDS.get(cmd);
        if (handler == null)
        {
            return Resp.error("unknown command '" + cmd + "'");
        }
        return handler.apply(args);
    }

    private static String executeCommand(List<String> args)
    {
        String cmd = args.get(0).toUpperCase();
        String reply = executeLocal(args);
        ReplicationManager.propagateIfMaster(cmd, args, reply);
        AofManager.appendIfEnabled(cmd, args, reply);
        return reply;
    }
}
