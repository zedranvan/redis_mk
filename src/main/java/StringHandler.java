import java.util.List;

public class StringHandler{
	public static String set(List<String>args){
		String key = args.get(1);
		String val = args.get(2);
		Storage.store.put(key,val);
        Storage.touchKey(key);
		if(args.size() >= 5 && "PX".equalsIgnoreCase(args.get(3))){
			long durationMs = Long.parseLong(args.get(4));
			long deathTime = System.currentTimeMillis() + durationMs;
			Storage.expiryStore.put(key,deathTime);
		}else{
			Storage.expiryStore.remove(key);
		}
		return Resp.simpleString("OK");
	}

	public static String get(List<String> args){
		String key = args.get(1);
		Storage.purgeIfExpired(key);
		return Resp.bulkString(Storage.store.get(key));
	}

	public static String type(List<String> args){
		String key = args.get(1);
		Storage.purgeIfExpired(key);

		if(Storage.store.containsKey(key)) return Resp.simpleString("string");
		if(Storage.streamStore.containsKey(key)) return Resp.simpleString("stream");
		if(Storage.zsetStore.containsKey(key)) return Resp.simpleString("zset");
		List<String> list = Storage.listStore.get(key);
		if(list != null && !list.isEmpty()) return Resp.simpleString("list");

		return Resp.simpleString("none");
	}

	public static String incr(List<String>args){
		String key = args.get(1);
		Storage.purgeIfExpired(key);

		String val = Storage.store.get(key);
try{
	long num = (val == null) ? 1:Long.parseLong(val) + 1;

		Storage.store.put(key,String.valueOf(num));
		Storage.touchKey(key);
        return Resp.integer(num);
}catch(NumberFormatException e){
return Resp.error("value is not an integer or out of range");}
		
	}

	public static String strlen(List<String>args){
		String key = args.get(1);
		Storage.purgeIfExpired(key);
		String val = Storage.store.get(key);
		return Resp.integer(val == null ?  0: val.getBytes(java.nio.charset.StandardCharsets.ISO_8859_1).length);
	}
}