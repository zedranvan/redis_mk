import java.io.IOException;
import java.net.ServerSocket;
import java.io.InputStream;
import java.net.Socket;

public class Main {
  public static void main(String[] args){
       int port = 6379;
       try (ServerSocket serverSocket = new ServerSocket(port)){
         serverSocket.setReuseAddress(true);

         while(true){
            Socket clientSocket = serverSocket.accept();

            new Thread(() -> handleClient(clientSocket)).start();
         }
       }catch(IOException e){
          System.out.println("Server exception:" +e.getMessage());
       }
     }

     private static void handleClient(Socket clientSocket){
      try(clientSocket){
        InputStream inputStream = clientSocket.getInputStream();
        byte[] buffer = new byte[1024];
        int bytesRead;
        while ((bytesRead = inputStream.read(buffer)) != -1){

          String request = new String(buffer,0,bytesRead);
          String[] parts = request.split("\r\n");

          if(parts.length >= 3){
            String command = parts[2].toUpperCase();

            if("PING".equals(command)){
              clientSocket.getOutputStream().write("+PONG\r\n".getBytes());
            }else if("ECHO".equals(command) && parts.length>= 5){
              String arg = parts[4];
              String response = "$" + arg.length() +"\r\n" +arg+"\r\n";
              clientSocket.getOutputStream().write(response.getBytes());
            }
          }
          clientSocket.getOutputStream().flush();
        }
      }catch(IOException e){
        System.out.println("Client handler exception: " +e.getMessage());
      }
     }
  }
