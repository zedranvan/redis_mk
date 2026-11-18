import java.util.*;

public class RdbHandler{
	public static String dir ="";
	public static String dbfilename= "";

	public static String handleConfig(List<String>args){
		if(args.size() >= 3 && "GET".equalsIgnoreCase(args.get(1))){
			List<String>res = new ArrayList<>();
			for(int i = 2; i < args.size(); i++){
				String param = args.get(i);
				if ("dir".equalsIgnoreCase(param)) {
					res.add(param);
					res.add(dir);
				}
				else if ("dbfilename".equalsIgnoreCase(param)) {
					res.add(param);
					res.add(dbfilename);
				}

			}
			return Resp.stringArray(res);
		}
		return Resp.error("unsupported CONFIG subcommand");
	}
}