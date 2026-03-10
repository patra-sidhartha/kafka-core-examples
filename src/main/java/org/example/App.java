package org.example;


import org.apache.kafka.common.errors.DuplicateResourceException;

import java.util.*;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Hello world!
 *
 */
public class App extends Thread {
    public void run() {
        System.out.println("Inside run ...");
    }
//    public void start() {
//        System.out.println("start ...");
//    }
    public static void main( String[] args ) throws InterruptedException{
        App t = new App();
        Thread.currentThread().setPriority(1);
        Thread.sleep(1000);
        t.start();
        System.out.println(t.getPriority());
        System.out.println(Thread.currentThread().getPriority());
    }
}
