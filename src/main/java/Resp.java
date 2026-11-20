import java.util.*;
import java.io.*;
import java.nio.charset.StandardCharsets;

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
		return "$" + val.getBytes(StandardCharsets.ISO_8859_1).length + "\r\n" +val +"\r\n";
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

	public static String readLine(InputStream in) throws IOException{
		ByteArrayOutputStream buf = new ByteArrayOutputStream();
		int prev = -1;
		int cur;
		while((cur = in.read()) != -1){
			if(prev == '\r' && cur == '\n'){
				byte[] bytes = buf.toByteArray();
				return new String(bytes,0,bytes.length -1);
			}

			buf.write(cur);
			prev = cur;
		}
		return buf.size() == 0 ? null : buf.toString();
	}

	public static List<String> readRespArray(InputStream in) throws IOException{
		String line = readLine(in);
		while(line != null && line.isEmpty()){
			line = readLine(in);
		}
		if(line == null || !line.startsWith("*")){
			return null;
		}

		int count = Integer.parseInt(line.substring(1));
		List<String>args = new ArrayList<>(count);
		for(int i = 0; i < count ; i++){
			String lenLine = readLine(in);
			int len = Integer.parseInt(lenLine.substring(1));
			byte[] payload = in.readNBytes(len);
			in.readNBytes(2);
			args.add(new String(payload, StandardCharsets.ISO_8859_1));
		}
		return args;
	}
}