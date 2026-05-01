package tasks_Priority;

import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.Mapper;

import java.io.IOException;

public class priorityMapper extends Mapper<LongWritable, Text, Text, Text> {

    private Text outKey = new Text();
    private Text outValue = new Text();

    @Override
    protected void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {

        String line = value.toString().trim();

        // Skip empty lines
        if (line.isEmpty()) return;

        // Skip header
        if (line.toLowerCase().startsWith("task_id")) return;

        // Split safely
        String[] parts = line.split(",");

        if (parts.length < 5) return;

        String priority = parts[1].trim();
        String status = parts[2].trim();

        // Debug check (IMPORTANT)
        if (priority.isEmpty() || status.isEmpty()) return;

        // Normalize ONLY spacing (NOT logic)
        priority = capitalize(priority);
        status = status.toLowerCase().trim();   // << key fix

        // Ensure valid values only
        if (!status.equals("completed") &&
            !status.equals("pending") &&
            !status.equals("cancelled")) {
            return;
        }

        outKey.set(priority);
        outValue.set(status);

        context.write(outKey, outValue);
    }

    private String capitalize(String s) {
        if (s == null || s.isEmpty()) return s;
        return s.substring(0,1).toUpperCase() + s.substring(1).toLowerCase();
    }
}
        