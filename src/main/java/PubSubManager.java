import java.io.*;
import java.util.*;
import java.util.concurrent.*;

/**
 * Manages Pub/Sub channel subscriptions, subscribed-mode command gating,
 * message publishing/delivery, and client disconnect cleanup.
 */
public class PubSubManager
{
    private static final Set<String> ALLOWED_IN_SUBSCRIBED = Set.of(
        "SUBSCRIBE", "UNSUBSCRIBE", "PSUBSCRIBE", "PUNSUBSCRIBE", "PING", "QUIT"
    );

    // channel -> set of subscriber OutputStreams
    private static final Map<String, Set<OutputStream>> channels = new ConcurrentHashMap<>();

    /**
     * Handles Pub/Sub commands and enforces subscribed-mode restrictions using flat guard clauses.
     * Returns null when the command should proceed to normal execution.
     */
    public static String tryHandle(List<String> args, OutputStream out, Set<String> clientChannels)
    {
        String cmd = args.get(0).toUpperCase();

        if ("SUBSCRIBE".equals(cmd))
        {
            return subscribe(args.get(1), out, clientChannels);
        }
        if ("UNSUBSCRIBE".equals(cmd))
        {
            return unsubscribe(args.get(1), out, clientChannels);
        }
        if (clientChannels.isEmpty())
        {
            return null;
        }
        if ("PING".equals(cmd))
        {
            return Resp.stringArray(List.of("pong", ""));
        }
        if (!ALLOWED_IN_SUBSCRIBED.contains(cmd))
        {
            return Resp.error(
                "Can't execute '" + cmd.toLowerCase()
                + "': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET"
            );
        }
        return null;
    }

    public static String subscribe(String channel, OutputStream out, Set<String> clientChannels)
    {
        clientChannels.add(channel);
        channels.computeIfAbsent(channel, k -> ConcurrentHashMap.newKeySet()).add(out);

        return "*3\r\n"
             + Resp.bulkString("subscribe")
             + Resp.bulkString(channel)
             + Resp.integer(clientChannels.size());
    }

    public static String unsubscribe(String channel, OutputStream out, Set<String> clientChannels)
    {
        clientChannels.remove(channel);
        Set<OutputStream> subs = channels.get(channel);
        if (subs != null)
        {
            subs.remove(out);
        }

        return "*3\r\n"
             + Resp.bulkString("unsubscribe")
             + Resp.bulkString(channel)
             + Resp.integer(clientChannels.size());
    }

    public static String publish(List<String> args)
    {
        String channel = args.get(1);
        String message = args.get(2);
        Set<OutputStream> subs = channels.get(channel);
        if (subs == null || subs.isEmpty())
        {
            return Resp.integer(0);
        }

        byte[] payload = Resp.stringArray(List.of("message", channel, message)).getBytes(java.nio.charset.StandardCharsets.ISO_8859_1);
        int delivered = 0;
        for (OutputStream subOut : subs)
        {
            try
            {
                synchronized (subOut)
                {
                    subOut.write(payload);
                    subOut.flush();
                }
                delivered++;
            }
            catch (IOException e)
            {
                subs.remove(subOut);
            }
        }
        return Resp.integer(delivered);
    }

    public static void cleanup(OutputStream out, Set<String> clientChannels)
    {
        for (String channel : clientChannels)
        {
            Set<OutputStream> subs = channels.get(channel);
            if (subs != null)
            {
                subs.remove(out);
            }
        }
    }
}
