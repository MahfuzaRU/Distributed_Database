import java.io.*;
import java.util.*;
import org.apache.hadoop.fs.*;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapred.*;

public class TopWordCount {

    public static class TokenizerMap extends MapReduceBase implements Mapper<LongWritable, Text, Text, IntWritable> {
        @Override
        public void map(LongWritable key, Text value, OutputCollector<Text, IntWritable> output, Reporter reporter)
                throws IOException {
            StringTokenizer tokenizer = new StringTokenizer(value.toString());
            while (tokenizer.hasMoreTokens())
                output.collect(new Text(tokenizer.nextToken()), new IntWritable(1));
        }

    }

    public static class Combiner extends MapReduceBase implements Reducer<Text, IntWritable, Text, IntWritable> {

        @Override
        public void reduce(Text key, Iterator<IntWritable> values, OutputCollector<Text, IntWritable> output,
                Reporter reporter) throws IOException {

            int sum = 0;
            while (values.hasNext())
                sum += values.next().get();
            output.collect(key, new IntWritable(sum));
        }
    }

    public static class Reduce extends MapReduceBase implements Reducer<Text, IntWritable, Text, IntWritable> {
        private List<Map.Entry<String, Integer>> list = new ArrayList<>();
        private OutputCollector<Text, IntWritable> out;

        @Override
        public void reduce(Text key, Iterator<IntWritable> values, OutputCollector<Text, IntWritable> output,
                Reporter reporter) throws IOException {
            this.out = output;
            int sum = 0;
            while (values.hasNext())
                sum += values.next().get();
            list.add(new AbstractMap.SimpleEntry<>(key.toString(), sum));
        }

        @Override
        public void close() throws IOException {
            list.sort((a, b) -> b.getValue().compareTo(a.getValue()));
            int rank = 0;
            int lastCount = -1;
            for (Map.Entry<String, Integer> entry : list) {
                if (lastCount != entry.getValue()) {
                    rank++;
                    lastCount = entry.getValue();
                }
                if (rank <= 3) {
                    out.collect(new Text(entry.getKey()), new IntWritable(entry.getValue()));
                }
            }
        }
    }

    public static void main(String[] args) throws IOException {
        JobConf conf = new JobConf(TopWordCount.class);

        conf.setJobName("Top Word");
        conf.setOutputKeyClass(Text.class);
        conf.setOutputValueClass(IntWritable.class);
        conf.setMapperClass(TokenizerMap.class);
        conf.setCombinerClass(Combiner.class);
        conf.setReducerClass(Reduce.class);

        conf.setInputFormat(TextInputFormat.class);
        conf.setOutputFormat(TextOutputFormat.class);

        FileInputFormat.setInputPaths(conf, new Path(args[0]));
        FileOutputFormat.setOutputPath(conf, new Path(args[1]));

        JobClient.runJob(conf);

    }
}