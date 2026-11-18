import java.util.*;
import java.util.function.Function;

/**
 * Holds per-connection transaction state (MULTI/EXEC/DISCARD/WATCH/UNWATCH)
 * so Main.handleClient does not mix socket I/O with optimistic-locking logic.
 */
public class TransactionContext
{
    private boolean inTransaction = false;
    private final List<List<String>> queue = new ArrayList<>();
    private final Map<String, Long> watchedVersions = new HashMap<>();

    /**
     * Handles transaction control commands or queues commands while inside MULTI.
     * Returns null when the caller should execute the command immediately.
     */
    public String tryHandle(List<String> args, Function<List<String>, String> executor)
    {
        String cmd = args.get(0).toUpperCase();
        return switch (cmd)
        {
            case "MULTI"   -> startMulti();
            case "EXEC"    -> exec(executor);
            case "DISCARD" -> discard();
            case "WATCH"   -> watch(args);
            default        -> handleOther(cmd, args);
        };
    }

    private String startMulti()
    {
        if (inTransaction)
        {
            return Resp.error("MULTI calls can not be nested");
        }
        inTransaction = true;
        queue.clear();
        return Resp.simpleString("OK");
    }

    private String exec(Function<List<String>, String> executor)
    {
        if (!inTransaction)
        {
            return Resp.error("EXEC without MULTI");
        }
        inTransaction = false;

        boolean isDirty = hasWatchedKeyChanged();
        if (isDirty)
        {
            clearState();
            return Resp.nullArray();
        }

        StringBuilder sb = new StringBuilder();
        sb.append("*").append(queue.size()).append("\r\n");
        for (List<String> queuedArgs : queue)
        {
            sb.append(executor.apply(queuedArgs));
        }
        clearState();
        return sb.toString();
    }

    private String discard()
    {
        if (!inTransaction)
        {
            return Resp.error("DISCARD without MULTI");
        }
        inTransaction = false;
        clearState();
        return Resp.simpleString("OK");
    }

    private String watch(List<String> args)
    {
        if (inTransaction)
        {
            return Resp.error("WATCH inside MULTI is not allowed");
        }
        for (int i = 1; i < args.size(); i++)
        {
            String key = args.get(i);
            watchedVersions.put(key, Storage.getVersion(key));
        }
        return Resp.simpleString("OK");
    }

    private String handleOther(String cmd, List<String> args)
    {
        if (inTransaction)
        {
            queue.add(args);
            return Resp.simpleString("QUEUED");
        }
        if ("UNWATCH".equals(cmd))
        {
            watchedVersions.clear();
            return Resp.simpleString("OK");
        }
        return null;
    }

    private boolean hasWatchedKeyChanged()
    {
        for (Map.Entry<String, Long> entry : watchedVersions.entrySet())
        {
            if (Storage.getVersion(entry.getKey()) != entry.getValue())
            {
                return true;
            }
        }
        return false;
    }

    private void clearState()
    {
        queue.clear();
        watchedVersions.clear();
    }
}
