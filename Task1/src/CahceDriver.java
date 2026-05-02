import java.net.URI;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;



/*
 - CacheDriver configures and submits the Employee Department Enrichment
 - MapReduce job.
 
 - Usage: CacheDriver <input> <output> <cache_file_hdfs_uri>
 
 - Example:
 -   hadoop jar cache.jar CacheDriver \
 -     /user/cloudera/input/employee_activity.log \
 -     /user/cloudera/output/dept_hours \
 -     hdfs://localhost:8020/user/cloudera/input/dept_lookup.txt
 */

public class CacheDriver extends Configured implements Tool {
	
	/*
     * run() configures and launches the MapReduce job.
     * Implements Tool interface to support generic Hadoop options (e.g. -D flags).
     */
	
    public int run(String[] args) throws Exception {
    	
        // Validate that all required arguments are provided
        if (args.length < 3) {
            System.err.println("Usage: CacheDriver <input> <output> <cache_file>");
            return -1;
        }
        
        Configuration conf = getConf();
        // Create a new job instance with a descriptive name
        Job job = Job.getInstance(conf, "Employee Department Enrichment");
        
     // Set the jar containing the driver class for cluster deployment
        job.setJarByClass(CacheDriver.class);
        
        // Assign Mapper and Reducer classes
        job.setMapperClass(CacheMapper.class);
        job.setReducerClass(CacheReducer.class);
        
     // Use CacheReducer as Combiner — safe because summation is associative
        // and commutative; reduces shuffle data volume on large datasets
        job.setCombinerClass(CacheReducer.class);
        
     // Single reducer ensures a single sorted output file (part-r-00000)
        job.setNumReduceTasks(1);
        
     // Register the department lookup file with the Distributed Cache
        // It will be localized to each mapper task's working directory before execution
        job.addCacheFile(new URI(args[2]));
        
     // Define output key/value types (must match Reducer output)
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(LongWritable.class);
        
        // Auto-delete existing output directory to allow re-runs without manual cleanup
        Path outputPath = new Path(args[1]);
        FileSystem fs = FileSystem.get(conf);
        if (fs.exists(outputPath)) {
            fs.delete(outputPath, true);
            System.out.println(">>> Deleted existing output: " + args[1]);
        }
        
     // Set input and output paths from command-line arguments
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, outputPath);

     // Submit job and wait for completion; return 0 on success, 1 on failure
        return job.waitForCompletion(true) ? 0 : 1;
    }
    
    /*
     - main() entry point — delegates to ToolRunner to support
     - standard Hadoop configuration options via command line.
     */
    
    public static void main(String[] args) throws Exception {
        int exitCode = ToolRunner.run(new CacheDriver(), args);
        System.exit(exitCode);
    }
}