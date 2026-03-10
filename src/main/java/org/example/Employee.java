package org.example;

public class Employee {
    private int empId;
    private String name;
    private double sal;
    private int dept;
    private int age;

    public Employee(int empId, String name, double sal, int dept, int age) {
        this.empId = empId;
        this.name = name;
        this.sal = sal;
        this.dept = dept;
        this.age = age;
    }


    public int getEmpId() {
        return empId;
    }

    public void setEmpId(int empId) {
        this.empId = empId;
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public double getSal() {
        return sal;
    }

    public void setSal(double sal) {
        this.sal = sal;
    }

    public int getDept() {
        return dept;
    }

    public void setDept(int dept) {
        this.dept = dept;
    }

    public int getAge() {
        return age;
    }

    public void setAge(int age) {
        this.age = age;
    }

    @Override
    public String toString() {
        return "Employee{" +
                "empId=" + empId +
                ", name='" + name + '\'' +
                ", sal=" + sal +
                ", dept=" + dept +
                ", age=" + age +
                '}';
    }
}
