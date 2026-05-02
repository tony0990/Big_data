import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.Reducer;
import java.io.IOException;

/*
- CacheReducer sums all hoursWorked values for each departmentName key.


- This class is also used as the Combiner in CacheDriver because
- summation is both associative and commutative — it is safe to
- partially aggregate on each mapper node before the shuffle phase,
- significantly reducing network I/O on large datasets.

*/


public class CacheReducer extends Reducer<Text, LongWritable, Text, LongWritable> {
	
	// Reusable writable to hold the aggregated result
    private LongWritable result = new LongWritable();
    
    /*
     * reduce() is called once per unique department key.
     * It iterates over all hoursWorked values for that department
     * and emits the total sum.
     */
    
    @Override
    protected void reduce(Text key, Iterable<LongWritable> values, Context context)
            throws IOException, InterruptedException {
        long totalHours = 0;
        
        // Sum all hours emitted by the mapper for this department
        for (LongWritable val : values) {
            totalHours += val.get();
        }
        
     // Emit: (departmentName, totalHours)
        result.set(totalHours);
        context.write(key, result);
    }
}
