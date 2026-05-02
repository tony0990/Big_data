import java.io.*;
import java.net.URI;
import java.util.HashMap;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.Mapper;

/*
 - CacheMapper reads employee activity records and enriches each record
 - with a department name looked up from the Distributed Cache file.
 - Input:  <employeeId>,<hoursWorked>  (one record per line)
 - Output: (departmentName, hoursWorked)
 */

public class CacheMapper extends Mapper<LongWritable, Text, Text, LongWritable> {
	
	// HashMap to hold employeeId -> departmentName mappings loaded from cache
    private HashMap<String, String> deptMap = new HashMap<>();
    
 // Reusable output key and value to avoid creating new objects per record
    private Text outKey = new Text();
    private LongWritable outVal = new LongWritable();
    
    
    /*
     - setup() runs once per Mapper task before any map() calls.
     - It loads the department lookup file from the Distributed Cache
     - into an in-memory HashMap for fast O(1) lookups during mapping.
     */
    @Override
    protected void setup(Context context) throws IOException, InterruptedException {
    	
    	// Retrieve the list of files registered in the Distributed Cache
        URI[] cacheFiles = context.getCacheFiles();
        if (cacheFiles != null && cacheFiles.length > 0) {
        	// Extract just the filename (cache files are localized to the task's working directory)
            String fileName = new File(cacheFiles[0].getPath()).getName();
            System.err.println("DEBUG: Loading cache file: " + fileName);
            
         // Open the localized cache file for reading
            BufferedReader br = new BufferedReader(new FileReader(fileName));
            String line;
            while ((line = br.readLine()) != null) {
                line = line.trim();
                
             // Skip blank lines
                if (line.isEmpty()) continue;
                
             // Expected format: employeeId,departmentName
                String[] parts = line.split(",");
                if (parts.length >= 2) {
                	// Store mapping: employeeId -> departmentName
                    deptMap.put(parts[0].trim(), parts[1].trim());
                }
            }
            br.close();
            System.err.println("DEBUG: Loaded " + deptMap.size() + " records into cache.");
        } else {
        	 // No cache file found — lookups will default to UNKNOWN_ for all records
            System.err.println("ERROR: No cache files found!");
        }
    }
    
    /*
     - map() is called once per input line from the activity log.
     - It parses the employeeId and hoursWorked, looks up the department
     - name from the HashMap, and emits (departmentName, hoursWorked).
     - Malformed lines and non-numeric hours are skipped with a warning.
     */
    
    @Override
    protected void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {
    	// Normalize line: trim whitespace and remove Windows-style carriage returns
    	String line = value.toString().trim().replace("\r", "");
    	
        // Skip empty lines
        if (line.isEmpty()) return;

        // Split on comma; expect at least: employeeId, hoursWorked
        String[] parts = line.split(",");
        if (parts.length < 2) return;
        

        String employeeId = parts[0].trim();

        long hours;
        try {
        	
        	// Parse as Double first to handle decimal values, then round to long
            hours = Math.round(Double.parseDouble(parts[1].trim()));
        } catch (NumberFormatException e) {
        	// Skip records with unparseable hours — log for diagnostic purposes
            System.err.println("WARNING: Invalid hours in line: " + line);
            return;
        }
        
     // Look up department name; fall back to UNKNOWN_ if employeeId not in cache
        String dept = deptMap.containsKey(employeeId) ? deptMap.get(employeeId) : "UNKNOWN_";
        outKey.set(dept);
        outVal.set(hours);
        context.write(outKey, outVal);
    }
}