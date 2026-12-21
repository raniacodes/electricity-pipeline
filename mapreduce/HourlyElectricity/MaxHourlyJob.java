package HourlyElectricity;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class MaxHourlyJob {
    public static void main(String[] args) throws Exception {
        new MaxHourlyJob().run(args);
    }
    public void run(String[] args) throws Exception {
        Path inPath = new Path(args[0]);
        Path outPath = new Path(args[1]);
        System.out.println(inPath.toString());
        System.out.println(outPath.toString());
        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf);
        job.setJarByClass(MaxHourlyJob.class);
        job.setJobName("Max Hourly Electricity");

        job.setMapperClass(HourlyElectricityMapper.class);
        job.setReducerClass(HourlyElectricityReducer.class);

        job.setNumReduceTasks(1);

        FileInputFormat.setInputDirRecursive(job, true);
        FileInputFormat.addInputPath(job, inPath);
        FileOutputFormat.setOutputPath(job, outPath);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(DoubleWritable.class);

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }

}
