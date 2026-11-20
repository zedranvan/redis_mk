import java.util.Map;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

public class Storage{
	public static final Map<String,String> store = new ConcurrentHashMap<>();
	public static final Map<String,Long> expiryStore = new ConcurrentHashMap<>();
	public static final Map<String,List<String>> listStore = new ConcurrentHashMap<>();
	public static final Map<String,List<StreamEntry>> streamStore = new ConcurrentHashMap<>();
	public static final Map<String,Map<String,Double>> zsetStore = new ConcurrentHashMap<>();

	public static final Map<String,Long> keyVersions = new ConcurrentHashMap<>();

	public static void touchKey(String key){
		keyVersions.compute(key,(k,v) -> (v == null ? 1L:v + 1L));

	}
	public static long getVersion(String key){
		return keyVersions.getOrDefault(key,0L);
	}

	/** Removes an expired string key if its deadline has passed and bumps its version. */
	public static void purgeIfExpired(String key){
		Long deathTime = expiryStore.get(key);
		if(deathTime != null && System.currentTimeMillis() > deathTime){
			store.remove(key);
			expiryStore.remove(key);
			touchKey(key);
		}
	}
}