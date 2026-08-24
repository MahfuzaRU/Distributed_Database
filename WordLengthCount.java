import java.io.IOException;
import java.util.StringTokenizer;

//import javax.naming.Context;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
 
public class WordLengthCount {
 
    // Mapper: For each word emit (word_length, 1)
    public static class LengthMapper
            extends Mapper<LongWritable, Text, IntWritable, IntWritable> {
 
        private final static IntWritable one = new IntWritable(1);
        private IntWritable wordLength = new IntWritable();
 
        public void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {
 
            StringTokenizer tokenizer =
                    new StringTokenizer(value.toString());
 
            while (tokenizer.hasMoreTokens()) {
 
                String word = tokenizer.nextToken();

                // Count word length including punctuation
                wordLength.set(word.length());

                context.write(wordLength, one);
 
                // Remove punctuation such as .
                // word = word.replaceAll("[^A-Za-z0-9]", "");
 
                // if (!word.isEmpty()) {
                //     wordLength.set(word.length());
                //     context.write(wordLength, one);
                // }
            }
        }
    }
 
    // Reducer: Sum counts for each word length
    public static class LengthReducer
            extends Reducer<IntWritable, IntWritable,
                            IntWritable, IntWritable> {
 
        public void reduce(
                IntWritable key,
                Iterable<IntWritable> values,
                Context context)
                throws IOException, InterruptedException {
 
            int sum = 0;
 
            for (IntWritable value : values) {
                sum += value.get();
            }
 
            context.write(key, new IntWritable(sum));
        }
    }
 
    public static void main(String[] args) throws Exception {
 
        Configuration conf = new Configuration();
 
        Job job = Job.getInstance(conf, "Word Length Count");
 
        job.setJarByClass(WordLengthCount.class);
 
        job.setMapperClass(LengthMapper.class);
        job.setReducerClass(LengthReducer.class);
 
        job.setOutputKeyClass(IntWritable.class);
        job.setOutputValueClass(IntWritable.class);
 
        FileInputFormat.addInputPath(
                job, new Path(args[0]));
 
        FileOutputFormat.setOutputPath(
                job, new Path(args[1]));
 
        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
