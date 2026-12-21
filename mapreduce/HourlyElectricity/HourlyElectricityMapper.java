package HourlyElectricity;

import java.io.IOException;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

public class HourlyElectricityMapper extends Mapper<LongWritable, Text, Text, DoubleWritable> {

    @Override
    public void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {

        String[] fields = value.toString().split("\t");

        try {
            String house = fields[1];
            String date = fields[2];
            String hour = fields[3].substring(0, 2);
            double reading = Double.parseDouble(fields[4]);

            context.write(new Text(house + "," + date + "," + hour),
                    new DoubleWritable(reading));
        } catch (Exception e) {
            // bad or empty line: skip it
        }
    }
}
