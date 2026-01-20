package core.utils;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * @author jonathan.ji
 */
public class StringUtil {
    private static Pattern PATH_TYPE_REGEX = Pattern.compile("^([a-zA-Z]+)");


    public static boolean forceBoolean(String value) {
        if (value == null) {
            return false;
        }
        return Boolean.parseBoolean(value.toLowerCase());
    }


    public static String pathType(String path) {
        Matcher matcher = PATH_TYPE_REGEX.matcher(path);
        if (matcher.find()) {
            return matcher.group(1);
        } else {
            return "";
        }
    }
}
