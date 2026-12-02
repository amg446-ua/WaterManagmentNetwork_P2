import java.net.*;
import java.util.*;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.SQLException;

public class WM_Central{

    public static void createTable(){
        String url = WM_Central_Thread.URL_BD;
        String sql = "CREATE TABLE IF NOT EXISTS aspersores (" +
                    "id TEXT PRIMARY KEY, " +
                    "estado TEXT, " +
                    "operario_actual TEXT, " +
                    "caudal_actual REAL DEFAULT 0, " + 
                    "volumen_actual REAL DEFAULT 0, " +
                    "ubicacion TEXT, " +
                    "credencial_hash TEXT)";

        try (var conn = DriverManager.getConnection(url);
            var stmt = conn.createStatement()) {
            stmt.execute(sql);
            //stmt.execute("ALTER TABLE aspersores ADD COLUMN direccion TEXT DEFAULT '-'");
            System.out.println("Tabla 'aspersores' lista");
        } catch (SQLException e) {
            System.err.println("ERROR creando tabla: " + e.getMessage());
        }
        String sqlAlter = "ALTER TABLE aspersores ADD COLUMN direccion TEXT DEFAULT '-'";
        try (var conn = DriverManager.getConnection(url);
            var stmt = conn.createStatement()) {
            stmt.execute(sqlAlter);
        } catch (SQLException e) {
            if (!e.getMessage().contains("duplicate column name")) {
                System.err.println("Aviso en ALTER TABLE: " + e.getMessage());
            }
        }
    }

    public static void createTableClima(){
        String url = WM_Central_Thread.URL_BD;
        String sql = "CREATE TABLE IF NOT EXISTS clima ( " + 
        "id TEXT PRIMARY KEY, " +
        "ciudad TEXT, " +
        "descripcion TEXT, " + 
        "alerta INTEGER DEFAULT 0, " +
        "temperatura REAL)";

        try(var conn = DriverManager.getConnection(url); var stmt = conn.createStatement()){
            stmt.execute(sql);
            System.out.println("Tabla clima lista");
        }catch(SQLException e){
            System.err.println("Error creando tabla clima: " + e.getMessage());
        }
    }


    public static void createOperatorTable(){
        String url = WM_Central_Thread.URL_BD;
        String sql = "CREATE TABLE IF NOT EXISTS operarios (" + 
                    "id TEXT PRIMARY KEY, " + 
                    "nombre TEXT)";

        try(var conn = DriverManager.getConnection(url); var stmt = conn.createStatement()){
            stmt.execute(sql);
            System.out.println("Tabla 'operarios' lista");
        }catch(SQLException e){
            System.err.println("ERROR creanto tabla: " + e.getMessage());
        }
    }

    public static void insertartOperarios(){
        String url = WM_Central_Thread.URL_BD;
        String sql = "INSERT OR IGNORE INTO operarios (id, nombre) VALUES (?, ?)";

        String[][] datos = {
            {"FO-01", "Adrián Muñoz"},
            {"FO-02", "Javier Rentero"},
            {"FO-03", "Fran Sol"},
            {"FO-04", "Carlos Abad"},
            {"FO-05", "Beto Company"},
            {"FO-06", "Oriol Soldevila"},
            {"FO-07", "Victor Narro"}
        };

        try(var conn = DriverManager.getConnection(url); var pstmt = conn.prepareStatement(sql)){

            for(String[] dato : datos){
                pstmt.setString(1, dato[0]);
                pstmt.setString(2, dato[1]);
                pstmt.executeUpdate();
            }

            System.out.println("Datos de prueba de operarios insertados");

        }catch(SQLException e){
            System.err.println("ERROR insertando datos " + e.getMessage());
        }
    }

    public static void insertarDatosPrueba(){
        String url = WM_Central_Thread.URL_BD;
        String sql = "INSERT OR IGNORE INTO aspersores (id, estado, operario_actual, caudal_actual, volumen_actual, ubicacion, direccion) VALUES (?, ?, ?, ?, ?, ?, ?)";

        String[][] datos = {};

        try (var conn = DriverManager.getConnection(url);
            var pstmt = conn.prepareStatement(sql)) {

            for (String[] fila : datos) {
                pstmt.setString(1, fila[0]);
                pstmt.setString(2, fila[1]);
                if (fila[2].equals("NULL")) {
                    pstmt.setNull(3, java.sql.Types.VARCHAR);
                } else {
                    pstmt.setString(3, fila[2]);
                }
                pstmt.setDouble(4, 0.0);
                pstmt.setDouble(5, 0.0); 
                pstmt.setString(6, fila[3]); 
                pstmt.executeUpdate();
            }
            System.out.println("Datos de prueba insertados.");

        } catch (SQLException e) {
            System.err.println("ERROR insertando datos: " + e.getMessage());
        }
    }

    public static void inicializarEstados(){
        String url = WM_Central_Thread.URL_BD;
        var sql = "UPDATE aspersores SET " +
            "operario_actual = CASE WHEN estado = 'REGANDO' THEN operario_actual ELSE NULL END, " +
            "estado = 'DESCONECTADA', " +
            "caudal_actual = 0, volumen_actual = 0";
        try (var conn = DriverManager.getConnection(url);
            var pstmt = conn.prepareStatement(sql)) {
            pstmt.executeUpdate();
            //System.out.println(filas + " estaciones marcadas como DESCONECTADA al arrancar CENTRAL.");
        } catch (SQLException e) {
            System.err.println("Error inicializando estados: " + e.getMessage());
        }
    }
    
    public static void actualizarUbicacion(String id_estacion, String ubicacionCompleta){
        String[] partes = ubicacionCompleta.split("-", 2); // separa en MÁXIMO 2: ciudad | resto
        String ciudad = partes[0];
        String direccion = partes.length > 1 ? partes[1] : "-";

        var url = WM_Central_Thread.URL_BD;
        var sql = "UPDATE aspersores SET ubicacion = ?, direccion = ? WHERE id = ?";
        try (var conn = DriverManager.getConnection(url); var pstmt = conn.prepareStatement(sql)) {
            pstmt.setString(1, ciudad);
            pstmt.setString(2, direccion);
            pstmt.setString(3, id_estacion);
            pstmt.executeUpdate();
        } catch (SQLException e) {
            System.err.println("Error actualizando ubicación: " + e.getMessage());
        }
    }

    

    public static void main(String args[]){

        String puerto_Servidor = "";
        String broker = "";

        try{
            if(args.length < 2){
                System.out.println("Error. Número de argumentos inválidos");
                System.out.println("$./Servidor <Puerto_Servidor> <Broker_Kafka>");
                System.exit(1);
            }

            puerto_Servidor = args[0];
            broker = args[1];

            createTable();
            insertarDatosPrueba();
            inicializarEstados();

            createOperatorTable();
            insertartOperarios();
            createTableClima();

            ServerSocket skServidor = new ServerSocket(Integer.parseInt(puerto_Servidor));
            System.out.println("Escucho el puerto " + puerto_Servidor);

            new KafkaConsumer_Thread(broker).start();
            new KafkaPeticiones_Thread(broker).start();
            new MenuOperador_Thread(broker).start();
            new KafkaAlertas_Thread(broker).start();

            for(;;){
                Socket skCliente = skServidor.accept();
                System.out.println("Esperando cliente...");

                Thread t = new WM_Central_Thread(skCliente, broker);
                t.start();
            }
        }catch(Exception e){
            System.out.println("Error: " + e.toString());
        }
    }
}