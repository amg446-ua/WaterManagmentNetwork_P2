import java.io.FileInputStream;
import java.net.*;
import java.util.*;

import javax.net.ssl.*;
import java.io.*;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.security.KeyStore;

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
                    "credencial_hash TEXT, token_hash TEXT, token_expira INTEGER)";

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

    public static void createAuditoriaTable(){
        String url = WM_Central_Thread.URL_BD;
        String sql = "CREATE TABLE IF NOT EXISTS auditoria (" +
        "id INTEGER PRIMARY KEY AUTOINCREMENT, " +
        "fecha TEXT DEFAULT (datetime('now', 'localtime')), " + 
        "tipo TEXT, origen TEXT, estacion_id TEXT, ip TEXT, detalle TEXT, " + 
        "accion TEXT DEFAULT 'ERROR', resultado TEXT DEFAULT 'ERROR', operario_id TEXT)";

        try(var conn = DriverManager.getConnection(url); var stmt = conn.createStatement()){
            stmt.execute(sql);
            System.out.println("Tabla auditoria lista");
        }catch(SQLException e){
            System.err.println("Error creando tabla: " + e.getMessage());
        }
    }

    public static void createWMWTable(){
        String url = WM_Central_Thread.URL_BD;
        String sql = "CREATE TABLE IF NOT EXISTS wmw_mensajes (" +
        "id INTEGER PRIMARY KEY AUTOINCREMENT, " +
        "fecha TEXT DEFAULT (datetime('now', 'localtime')), " + 
        "tipo TEXT, estacion_id TEXT, detalle TEXT)";

        try(var conn = DriverManager.getConnection(url); var stmt = conn.createStatement()){
            stmt.execute(sql);
            System.out.println("Tabla mensajes_wmw lista");
        }catch(SQLException e){
            System.err.println("Error creando tabla: " + e.getMessage());
        }
    }

    public static synchronized void registrarAuditoria(String tipo, String accion, String resultado, String origen, String estacion_id, String operario_id, String ip, String detalle){
        String sql = "INSERT INTO auditoria (tipo, accion, resultado, origen, estacion_id, operario_id, ip, detalle) VALUES (?, ?, ?, ?, ?, ?, ?, ?)";

        try(var conn = DriverManager.getConnection(WM_Central_Thread.URL_BD); var pstmt = conn.prepareStatement(sql)){
            pstmt.setString(1, tipo);
            pstmt.setString(2, accion);
            pstmt.setString(3, resultado);
            pstmt.setString(4, origen);
            pstmt.setString(5, estacion_id);
            pstmt.setString(6, operario_id);
            pstmt.setString(7, ip);
            pstmt.setString(8, detalle);
            pstmt.executeUpdate();
        }catch(SQLException e){
            System.err.println("Error insertando en la tabla auditoria: " + e.getMessage());
        }
    }

    public static void registrarMensajes_WMW(String tipo, String estacion_id, String detalle){
        String url = WM_Central_Thread.URL_BD;
        String sql = "INSERT INTO wmw_mensajes (tipo, estacion_id, detalle) VALUES (?, ?, ?)";

        try(var conn = DriverManager.getConnection(url); var pstmt = conn.prepareStatement(sql)){
            pstmt.setString(1, tipo);
            pstmt.setString(2, estacion_id);
            pstmt.setString(3, detalle);
            pstmt.executeUpdate();
        }catch(SQLException e){
            System.err.println("Error insertando los valores en la tabla wmw_mensajes: " + e.getMessage());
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

    public static SSLServerSocket crearSocketSeguro(int puerto) throws Exception{
        String rutaP12 = "../certs/central.p12";
        char[] password = System.getenv("CONTRA").toCharArray();
        
        // Cargamos archivo .p12 en el KeyStore
        KeyStore keyStore = KeyStore.getInstance("PKCS12");
        try(FileInputStream fis = new FileInputStream(rutaP12)){
            keyStore.load(fis, password);
        }

        // Inicializamos el KeyManagerFactory con el KeyStore
        KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(keyStore, password);

        // Configuramos el contexto SSL/TLS (Recomendable TLSv1.3 o TLSv1.2)
        SSLContext sslContext = SSLContext.getInstance("TLSv1.3");
        sslContext.init(kmf.getKeyManagers(), null, null);

        return (SSLServerSocket) sslContext.getServerSocketFactory().createServerSocket(puerto);
        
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
            createAuditoriaTable();
            createWMWTable();

            //ServerSocket skServidor = new ServerSocket(Integer.parseInt(puerto_Servidor));
            ServerSocket skServidor = crearSocketSeguro(Integer.parseInt(puerto_Servidor));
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