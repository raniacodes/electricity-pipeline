package DailyElectricity;

import java.io.IOException;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

public class DailyElectricityMapper extends Mapper<LongWritable, Text, Text, Text> {
    @Override
    public void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {

        String[] fields = value.toString().split("\t");
        try {
            String house = fields[1];
            String date = fields[2];
            double reading = Double.parseDouble(fields[4]);
            context.write(new Text(house), new Text(date + "," + reading));
        } catch (Exception e) {
            // bad or empty line: skip it
        }
    }
}
