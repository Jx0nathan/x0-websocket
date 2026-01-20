package core.utils;

import org.apache.commons.io.IOUtils;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

public class GzipUtil {

    public static byte[] compressText(String text) throws IOException {
        try (ByteArrayOutputStream bos = new ByteArrayOutputStream(text.length());
             GZIPOutputStream gis = new GZIPOutputStream(bos)) {
            gis.write(text.getBytes(StandardCharsets.UTF_8));
            gis.finish(); // 必须调用finish()来完成压缩
            return bos.toByteArray();
        }
    }

    public static String decompress(byte[] compressed, int offset, int length) throws IOException {
        try (ByteArrayInputStream bis = new ByteArrayInputStream(compressed, offset, length);
             GZIPInputStream gis = new GZIPInputStream(bis)) {
            byte[] bytes = IOUtils.toByteArray(gis);
            return new String(bytes, StandardCharsets.UTF_8);
        }
    }

    public static String decompress(byte[] compressed) throws IOException {
        return decompress(compressed, 0, compressed.length);
    }
}
