package DailyElectricity;

import java.io.IOException;
import java.util.HashMap;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

public class DailyElectricityReducer extends Reducer<Text, Text, Text, DoubleWritable> {

    @Override
    public void reduce(Text house, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {

        HashMap<String, double[]> days = new HashMap<>();

        for (Text v : values) {
            String[] parts = v.toString().split(",");
            String date = parts[0];
            double reading = Double.parseDouble(parts[1]);

            double[] minMax = days.get(date);
            if (minMax == null) {
                days.put(date, new double[] {reading, reading});
            } else {
                if (reading < minMax[0]) minMax[0] = reading;
                if (reading > minMax[1]) minMax[1] = reading;
            }
        }

        double total = 0;
        for (double[] minMax : days.values()) {
            total += minMax[1] - minMax[0];
        }
        double average = total / days.size();

        context.write(house, new DoubleWritable(average));
    }
}
