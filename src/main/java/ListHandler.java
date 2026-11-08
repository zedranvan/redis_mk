import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;


public class ListHandler{
	public static String rpush(List<String>args){
	String key = args.get(1);
	List<String> list = Storage.listStore.computeIfAbsent(key, k -> new CopyOnWriteArrayList<>());
	for(int i = 2; i < args.size(); i++){
		list.add(args.get(i));
	}
	return Resp.integer(list.size());
}
	public static String lpush(List<String> args) {
		String key = args.get(1);
		List<String> list = Storage.listStore.computeIfAbsent(key, k -> new CopyOnWriteArrayList<>());
		for (int i = 2; i < args.size(); i++) {
			list.add(0, args.get(i));
		}
		return Resp.integer(list.size());
	}

	public static String llen(List<String> args) {
		String key = args.get(1);
		List<String> list = Storage.listStore.get(key);
		return Resp.integer(list == null ? 0 : list.size());
	}

	public static String lrange(List<String> args){
		String key = args.get(1);
		int start = Integer.parseInt(args.get(2));
		int stop = Integer.parseInt(args.get(3));
		List<String> list = Storage.listStore.get(key);
		if(list == null || list.isEmpty()) return "*0\r\n";

		int size = list.size();
		if(start < 0) start = Math.max(0,size + start);
		if(stop < 0) stop = size + stop;
		if(stop >= size) stop = size - 1;
		if(start >= size || start > stop) return "*0\r\n";

		int count = stop - start + 1;
		StringBuilder sb = new StringBuilder();
		sb.append("*").append(count).append("\r\n");

		for(int i = start; i <= stop; i++){
			sb.append(Resp.bulkString(list.get(i)));
		}
		return sb.toString();
	}
	public static String lpop(List<String>args){
		String key = args.get(1);
		List<String> list = Storage.listStore.get(key);
		if(list == null || list.isEmpty()) return Resp.bulkString(null);

		if(args.size() == 2){
			return Resp.bulkString(list.remove(0));
		}
		int count = Integer.parseInt(args.get(2));
		int actualCount = Math.min(count,list.size());
		StringBuilder sb = new StringBuilder();
		sb.append("*").append(actualCount).append("\r\n");
		for (int i =0; i < actualCount; i++){
			sb.append(Resp.bulkString(list.remove(0)));
		}
		return sb.toString();
	}

	public static String blpop(List<String>args){
		String key = args.get(1);
		double timeoutSec = Double.parseDouble(args.get(2));
		long timeoutMs = (long)(timeoutSec * 1000);
		long deadLine = (timeoutMs == 0)?Long.MAX_VALUE : System.currentTimeMillis() + timeoutMs;
		String poppedItem = null;

		while(System.currentTimeMillis() <= deadLine){
			List<String> list = Storage.listStore.get(key);
			if(list != null && !list.isEmpty()){
				poppedItem = list.remove(0);
				break;
			}
			try{
				Thread.sleep(10);
			}catch(InterruptedException e){
				break;
			}
		}
		return (poppedItem != null) ? Resp.stringArray(List.of(key,poppedItem)):Resp.nullArray();
	}
}


