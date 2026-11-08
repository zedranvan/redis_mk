import java.util.Map;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

public class Storage{
	public static final Map<String,String> store = new ConcurrentHashMap<>();
	public static final Map<String,Long> expiryStore = new ConcurrentHashMap<>();
	public static final Map<String,List<String>> listStore = new ConcurrentHashMap<>();
	public static final Map<String,List<StreamEntry>> streamStore = new ConcurrentHashMap<>();
}