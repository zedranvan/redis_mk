import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.*;
import java.util.function.Function;

/**
 * Manages Redis 7 multi-part AOF persistence: directory/file/manifest setup,
 * startup command replay, and appending write commands.
 */
public class AofManager
{
    private static final Set<String> WRITE_COMMANDS = Set.of(
        "SET", "DEL", "INCR", "RPUSH", "LPUSH", "LPOP", "XADD"
    );

    private static final Object writeLock = new Object();
    private static volatile boolean enabled = false;
    private static FileOutputStream aofOut = null;

    public static void init(Function<List<String>, String> localExecutor)
    {
        if (!"yes".equalsIgnoreCase(ServerConfig.get("appendonly")))
        {
            return;
        }

        try
        {
            File aofDir = new File(ServerConfig.get("dir"), ServerConfig.get("appenddirname"));
            if (!aofDir.exists())
            {
                aofDir.mkdirs();
            }

            String baseName = ServerConfig.get("appendfilename");
            File manifestFile = new File(aofDir, baseName + ".manifest");
            List<String> incrFiles = loadIncrFilesFromManifest(manifestFile);

            if (incrFiles.isEmpty())
            {
                String defaultIncr = baseName + ".1.incr.aof";
                new File(aofDir, defaultIncr).createNewFile();
                String manifestContent = "file " + defaultIncr + " seq 1 type i\n";
                Files.writeString(manifestFile.toPath(), manifestContent, StandardCharsets.UTF_8);
                incrFiles.add(defaultIncr);
            }

            replayFiles(aofDir, incrFiles, localExecutor);

            File activeFile = new File(aofDir, incrFiles.get(incrFiles.size() - 1));
            activeFile.createNewFile();
            aofOut = new FileOutputStream(activeFile, true);
            enabled = true;
        }
        catch (IOException e)
        {
            System.out.println("AOF init exception: " + e.getMessage());
        }
    }

    private static List<String> loadIncrFilesFromManifest(File manifestFile) throws IOException
    {
        List<String> incrFiles = new ArrayList<>();
        if (!manifestFile.exists()) return incrFiles;

        for (String line : Files.readAllLines(manifestFile.toPath(), StandardCharsets.UTF_8))
        {
            String trimmed = line.trim();
            if (trimmed.isEmpty()) continue;
            String[] parts = trimmed.split("\\s+");
            if (parts.length >= 6 && "file".equals(parts[0]) && "i".equals(parts[5]))
            {
                incrFiles.add(parts[1]);
            }
        }
        return incrFiles;
    }

    private static void replayFiles(
            File aofDir, List<String> incrFiles, Function<List<String>, String> localExecutor) throws IOException
    {
        for (String fileName : incrFiles)
        {
            File file = new File(aofDir, fileName);
            if (!file.exists() || file.length() == 0) continue;

            try (InputStream in = new BufferedInputStream(new FileInputStream(file)))
            {
                List<String> cmdArgs;
                while ((cmdArgs = Resp.readRespArray(in)) != null)
                {
                    if (!cmdArgs.isEmpty())
                    {
                        localExecutor.apply(cmdArgs);
                    }
                }
            }
        }
    }

    public static void appendIfEnabled(String cmd, List<String> args, String reply)
    {
        if (!enabled || aofOut == null || !WRITE_COMMANDS.contains(cmd) || reply.startsWith("-"))
        {
            return;
        }

        byte[] bytes = Resp.stringArray(args).getBytes(StandardCharsets.UTF_8);
        synchronized (writeLock)
        {
            try
            {
                aofOut.write(bytes);
                aofOut.flush();
            }
            catch (IOException e)
            {
                System.out.println("AOF write exception: " + e.getMessage());
            }
        }
    }
}
