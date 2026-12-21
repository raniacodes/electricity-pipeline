package HourlyElectricity;

import java.io.IOException;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

public class HourlyElectricityReducer extends Reducer<Text, DoubleWritable, Text, DoubleWritable> {
    private String maxHour = "";
    private double maxUsage = -1;

    @Override
    public void reduce(Text key, Iterable<DoubleWritable> values, Context context)
            throws IOException, InterruptedException {

        double min = Double.MAX_VALUE;
        double max = 0;
        for (DoubleWritable v : values) {
            double reading = v.get();
            if (reading < min) min = reading;
            if (reading > max) max = reading;
        }

        double usage = max - min;
        if (usage > maxUsage) {
            maxUsage = usage;
            maxHour = key.toString();
        }
    }

    @Override
    protected void cleanup(Context context) throws IOException, InterruptedException {
        context.write(new Text(maxHour), new DoubleWritable(maxUsage));
    }
}
