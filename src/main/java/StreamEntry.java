import java.util.Map;

public class StreamEntry{
	public String id;
	public Map<String,String> fields;

	public StreamEntry(String id,Map<String,String> fields){
		this.id = id;
		this.fields = fields;
	}
}