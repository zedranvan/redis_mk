import java.util.List;

public class Resp{
	public static String simpleString(String val){
		return "+"+ val + "\r\n";

	}

	public static String error(String msg){
		return "-ERR " + msg + "\r\n";
	}

	public static String integer(long val){
		return ":" + val + "\r\n";
	}

	public static String bulkString(String val){
		if(val == null) return "$-1\r\n";
		return "$" + val.getBytes().length + "\r\n" +val +"\r\n";
	}

	public static String nullArray(){
		return "*-1\r\n";
	}

	public static String stringArray(List<String> items){
		StringBuilder sb = new StringBuilder();
		sb.append("*").append(items.size()).append("\r\n");
		for(String item : items){
			sb.append(bulkString(item));
		}
	
	return sb.toString();
	}
}