import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.*;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Manages Redis ACL authentication: ACL WHOAMI, ACL GETUSER, ACL SETUSER, AUTH,
 * and per-connection authentication enforcement.
 */
public class AclManager
{
    private static final List<String> defaultPasswords = new CopyOnWriteArrayList<>();

    public static boolean isNoPass()
    {
        return defaultPasswords.isEmpty();
    }

    public static String handleAcl(List<String> args)
    {
        if (args.size() < 2)
        {
            return Resp.error("wrong number of arguments for 'acl' command");
        }

        String sub = args.get(1).toUpperCase();
        if ("WHOAMI".equals(sub))
        {
            return Resp.bulkString("default");
        }
        if ("GETUSER".equals(sub))
        {
            return getUser();
        }
        if ("SETUSER".equals(sub))
        {
            return setUser(args);
        }
        return Resp.error("unknown ACL subcommand");
    }

    private static String getUser()
    {
        StringBuilder sb = new StringBuilder();
        sb.append("*4\r\n");
        sb.append(Resp.bulkString("flags"));
        if (defaultPasswords.isEmpty())
        {
            sb.append(Resp.stringArray(List.of("nopass")));
        }
        else
        {
            sb.append("*0\r\n");
        }
        sb.append(Resp.bulkString("passwords"));
        sb.append(Resp.stringArray(defaultPasswords));
        return sb.toString();
    }

    private static String setUser(List<String> args)
    {
        for (int i = 3; i < args.size(); i++)
        {
            String rule = args.get(i);
            if (rule.startsWith(">"))
            {
                String hash = sha256Hex(rule.substring(1));
                if (!defaultPasswords.contains(hash))
                {
                    defaultPasswords.add(hash);
                }
            }
        }
        return Resp.simpleString("OK");
    }

    public static boolean authenticate(List<String> args)
    {
        String username = (args.size() >= 3) ? args.get(1) : "default";
        String password = (args.size() >= 3) ? args.get(2) : args.get(1);

        if (!"default".equals(username))
        {
            return false;
        }
        if (defaultPasswords.isEmpty())
        {
            return true;
        }
        return defaultPasswords.contains(sha256Hex(password));
    }

    public static String wrongPassReply()
    {
        return "-WRONGPASS invalid username-password pair or user is disabled.\r\n";
    }

    public static String noAuthReply()
    {
        return "-NOAUTH Authentication required.\r\n";
    }

    private static String sha256Hex(String input)
    {
        try
        {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] digest = md.digest(input.getBytes(StandardCharsets.UTF_8));
            StringBuilder sb = new StringBuilder(digest.length * 2);
            for (byte b : digest)
            {
                sb.append(String.format("%02x", b & 0xFF));
            }
            return sb.toString();
        }
        catch (NoSuchAlgorithmException e)
        {
            throw new RuntimeException(e);
        }
    }
}
