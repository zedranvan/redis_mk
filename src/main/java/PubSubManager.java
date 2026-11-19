import java.io.OutputStream;
import java.util.*;
import java.util.concurrent.*;

public class PubSubManager
{
	private static final Map<String,Set<OutputStream>> channels = new ConcurrentHashMap<>();

	public static String subscribe(String channel,OutputStream out,Set<String> clientChannels)
	{
		clientChannels.add(channel);
		channels.computeIfAbsent(channel,k -> ConcurrentHashMap.newKeySet()).add(out);

		return "*3\r\n"
		+ Resp.bulkString("subscribe")
		+ Resp.bulkString(channel)
		+ Resp.integer(clientChannels.size());
	}

	public static void cleanup(OutputStream out,Set<String>clientChannels)
	{
		for(String channel : clientChannels)
		{
			Set<OutputStream> subs = channels.get(channel);
			if(subs != null) subs.remove(out);
		}
	}
}