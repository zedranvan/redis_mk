import java.util.*;

/**
 * Implements Redis Geospatial commands (GEOADD, GEOPOS, GEODIST, GEOSEARCH)
 * backed by Sorted Sets using 52-bit interleaved Geohash scores.
 */
public class GeoHandler
{
    private static final double MIN_LON = -180.0;
    private static final double MAX_LON = 180.0;
    private static final double MIN_LAT = -85.05112878;
    private static final double MAX_LAT = 85.05112878;
    private static final double EARTH_RADIUS_METERS = 6372797.560856;
    private static final double STEP_MAX = Math.pow(2, 26);

    public static String geoadd(List<String> args)
    {
        String key = args.get(1);

        // First validate all coordinate pairs before mutating the sorted set
        for (int i = 2; i + 2 < args.size(); i += 3)
        {
            double lon = Double.parseDouble(args.get(i));
            double lat = Double.parseDouble(args.get(i + 1));
            if (lon < MIN_LON || lon > MAX_LON || lat < MIN_LAT || lat > MAX_LAT)
            {
                return Resp.error(String.format(Locale.US, "invalid longitude,latitude pair %f,%f", lon, lat));
            }
        }

        int added = 0;
        for (int i = 2; i + 2 < args.size(); i += 3)
        {
            double lon = Double.parseDouble(args.get(i));
            double lat = Double.parseDouble(args.get(i + 1));
            String member = args.get(i + 2);
            long hash = encodeGeohash(lon, lat);
            added += SortedSetHandler.addMember(key, (double) hash, member);
        }
        return Resp.integer(added);
    }

    public static String geopos(List<String> args)
    {
        String key = args.get(1);
        Map<String, Double> zset = Storage.zsetStore.get(key);

        int count = args.size() - 2;
        StringBuilder sb = new StringBuilder();
        sb.append("*").append(count).append("\r\n");

        for (int i = 2; i < args.size(); i++)
        {
            String member = args.get(i);
            Double score = (zset == null) ? null : zset.get(member);
            if (score == null)
            {
                sb.append(Resp.nullArray());
            }
            else
            {
                double[] lonLat = decodeGeohash(score.longValue());
                sb.append(Resp.stringArray(List.of(
                    Double.toString(lonLat[0]),
                    Double.toString(lonLat[1])
                )));
            }
        }
        return sb.toString();
    }

    public static String geodist(List<String> args)
    {
        String key = args.get(1);
        String member1 = args.get(2);
        String member2 = args.get(3);
        String unit = (args.size() >= 5) ? args.get(4).toLowerCase() : "m";

        Map<String, Double> zset = Storage.zsetStore.get(key);
        if (zset == null) return Resp.bulkString(null);

        Double score1 = zset.get(member1);
        Double score2 = zset.get(member2);
        if (score1 == null || score2 == null)
        {
            return Resp.bulkString(null);
        }

        double[] pos1 = decodeGeohash(score1.longValue());
        double[] pos2 = decodeGeohash(score2.longValue());
        double distMeters = haversineMeters(pos1[0], pos1[1], pos2[0], pos2[1]);
        double converted = fromMeters(distMeters, unit);
        return Resp.bulkString(String.format(Locale.US, "%.4f", converted));
    }

    public static String geosearch(List<String> args)
    {
        String key = args.get(1);
        Map<String, Double> zset = Storage.zsetStore.get(key);
        if (zset == null || zset.isEmpty())
        {
            return "*0\r\n";
        }

        double centerLon = 0;
        double centerLat = 0;
        double radiusMeters = 0;

        for (int i = 2; i < args.size(); i++)
        {
            String token = args.get(i).toUpperCase();
            if ("FROMLONLAT".equals(token) && i + 2 < args.size())
            {
                centerLon = Double.parseDouble(args.get(i + 1));
                centerLat = Double.parseDouble(args.get(i + 2));
                i += 2;
            }
            else if ("FROMMEMBER".equals(token) && i + 1 < args.size())
            {
                Double memberScore = zset.get(args.get(i + 1));
                if (memberScore == null) return "*0\r\n";
                double[] pos = decodeGeohash(memberScore.longValue());
                centerLon = pos[0];
                centerLat = pos[1];
                i += 1;
            }
            else if ("BYRADIUS".equals(token) && i + 2 < args.size())
            {
                double r = Double.parseDouble(args.get(i + 1));
                String unit = args.get(i + 2).toLowerCase();
                radiusMeters = toMeters(r, unit);
                i += 2;
            }
        }

        List<String> matched = new ArrayList<>();
        for (Map.Entry<String, Double> entry : SortedSetHandler.getSortedEntries(zset))
        {
            double[] pos = decodeGeohash(entry.getValue().longValue());
            double dist = haversineMeters(centerLon, centerLat, pos[0], pos[1]);
            if (dist <= radiusMeters)
            {
                matched.add(entry.getKey());
            }
        }
        return Resp.stringArray(matched);
    }

    public static long encodeGeohash(double lon, double lat)
    {
        long lonBits = (long) (STEP_MAX * ((lon - MIN_LON) / (MAX_LON - MIN_LON)));
        long latBits = (long) (STEP_MAX * ((lat - MIN_LAT) / (MAX_LAT - MIN_LAT)));
        if (lonBits >= (1L << 26)) lonBits = (1L << 26) - 1;
        if (latBits >= (1L << 26)) latBits = (1L << 26) - 1;
        // Redis interleaves latitude into even bits and longitude into odd bits
        return spread(latBits) | (spread(lonBits) << 1);
    }

    public static double[] decodeGeohash(long hash)
    {
        long latBits = unspread(hash);
        long lonBits = unspread(hash >> 1);

        double lonMin = MIN_LON + (MAX_LON - MIN_LON) * (lonBits / STEP_MAX);
        double lonMax = MIN_LON + (MAX_LON - MIN_LON) * ((lonBits + 1) / STEP_MAX);
        double latMin = MIN_LAT + (MAX_LAT - MIN_LAT) * (latBits / STEP_MAX);
        double latMax = MIN_LAT + (MAX_LAT - MIN_LAT) * ((latBits + 1) / STEP_MAX);

        return new double[] { (lonMin + lonMax) / 2.0, (latMin + latMax) / 2.0 };
    }

    private static long spread(long v)
    {
        long result = 0;
        for (int i = 0; i < 26; i++)
        {
            if (((v >> i) & 1L) != 0)
            {
                result |= (1L << (2 * i));
            }
        }
        return result;
    }

    private static long unspread(long v)
    {
        long result = 0;
        for (int i = 0; i < 26; i++)
        {
            if (((v >> (2 * i)) & 1L) != 0)
            {
                result |= (1L << i);
            }
        }
        return result;
    }

    private static double haversineMeters(double lon1, double lat1, double lon2, double lat2)
    {
        double lat1Rad = Math.toRadians(lat1);
        double lat2Rad = Math.toRadians(lat2);
        double dLat = Math.toRadians(lat2 - lat1);
        double dLon = Math.toRadians(lon2 - lon1);

        double a = Math.sin(dLat / 2) * Math.sin(dLat / 2)
                 + Math.cos(lat1Rad) * Math.cos(lat2Rad) * Math.sin(dLon / 2) * Math.sin(dLon / 2);
        double c = 2 * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a));
        return EARTH_RADIUS_METERS * c;
    }

    private static double fromMeters(double meters, String unit)
    {
        return switch (unit)
        {
            case "km" -> meters / 1000.0;
            case "mi" -> meters / 1609.34;
            case "ft" -> meters / 0.3048;
            default   -> meters;
        };
    }

    private static double toMeters(double value, String unit)
    {
        return switch (unit)
        {
            case "km" -> value * 1000.0;
            case "mi" -> value * 1609.34;
            case "ft" -> value * 0.3048;
            default   -> value;
        };
    }
}
