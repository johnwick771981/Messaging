//# 1 "src/java/johnwick771981/smart/swift/ByteBufferPoolProperties.prejava"
//# 1 "<built-in>"
//# 1 "<command-line>"
//# 1 "/usr/include/stdc-predef.h" 1 3 4

/* This file is part of the GNU C Library.

   The GNU C Library is free software; you can redistribute it and/or
   modify it under the terms of the GNU Lesser General Public
   License as published by the Free Software Foundation; either
   version 2.1 of the License, or (at your option) any later version.

   The GNU C Library is distributed in the hope that it will be useful,
   but WITHOUT ANY WARRANTY; without even the implied warranty of
   MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
   Lesser General Public License for more details.


/* This header is separate from features.h so that the compiler can
   include it implicitly at the start of every compilation.  It must
   not itself include <features.h> or any other header that includes
   <features.h> because the implicit include comes before any feature
   test macros that may be defined in a source file before it first
   explicitly includes a system header.  GCC knows the name of this
   header in order to preinclude it.  */

/* glibc's intent is to support the IEC 559 math functionality, real
   and complex.  If the GCC (4.9 and later) predefined macros
   specifying compiler intent are available, use them to determine
   whether the overall intent is to support these features; otherwise,
   presume an older compiler has intent to support these features and
   define these macros by default.  */
//# 52 "/usr/include/stdc-predef.h" 3 4
/* wchar_t uses Unicode 10.0.0.  Version 10.0 of the Unicode Standard is
   synchronized with ISO/IEC 10646:2017, fifth edition, plus
   the following additions from Amendment 1 to the fifth edition:
   - 56 emoji characters
   - 285 hentaigana
   - 3 additional Zanabazar Square characters */
//# 1 "<command-line>" 2
//# 1 "src/java/johnwick771981/smart/swift/ByteBufferPoolProperties.prejava"

//# 1 "src/java/johnwick771981/smart/swift/ByteBufferPoolProperties.prejava"
/*
 * Copyright 2010 D.E. Shaw & Co.  All rights reserved.
 *
 * This software is the confidential and proprietary information
 * of D.E. Shaw & Co. ("Confidential Information").  You
 * shall not disclose such Confidential Information and shall use
 * it only in accordance with the terms of the license agreement
 * you entered into with D.E. Shaw & Co.
 */

package johnwick771981.smart.swift;

import johnwick771981.common.util.PropertiesHandler;

/*
 * The properties.
 * 
 * BEWARE: You cannot use commas or parentheses in the description, 
 *         since doing so will confuse the macro.
 */
//# 61 "src/java/johnwick771981/smart/swift/ByteBufferPoolProperties.prejava"
/*
 * Properties for this class all have the prefix 
 * "johnwick771981.smart.swift.byteBufferpool.".
 * We also need to define the special gettors for non-standard types. 
 */


/**
 * Properties used by ByteBufferPool.
 */
public class ByteBufferPoolProperties
{

// Set up the definition for the template, and then include it.


//# 1 "./src/java/johnwick771981/common/util/propertiesclass.h" 1
/*
 * propertiesclass.h
 *
 */

/*
 * Copyright (c) 2006 D. E. Shaw & Co., L.P. All rights reserved.
 *
 * This software is the confidential and proprietary information
 * of D. E. Shaw & Co., L.P. ("Confidential Information").  You
 * shall not disclose such Confidential Information and shall use
 * it only in accordance with the terms of the license agreement
 * you entered into with D. E. Shaw & Co., L.P.
 */

/*
 * The propertiesclass.h file is a template for generating XXXProperties
 * classes.  These classes are statically-initialized from Java properties
 * via the PropertiesHandler.
 *
 * The individual properties are defined via:
 *
 *   JPROP_PROPERTY_REQUIRED(name, type, prop, propType, description)
 *   JPROP_PROPERTY_OPTIONAL(name, type, prop, propType, default, description)
 *   JPROP_PROPERTY_BOOLEAN(name, prop, default, description)
 *
 *   name        - Name of the property used in the Java code, like get methods
 *                 and member names.
 *   type        - Java type of the property.
 *   prop        - Name of the property.
 *   propType    - Macro name of the type of the property.
 *   default     - Default value of the property.
 *   description - Description of the property.
 *
 * Valid types with their corresponding propTypes are:
 *
 *   type           propType
 *   --------------------------------------
 *   boolean        boolean
 *   Boolean        Boolean
 *   char           char
 *   Char           Char
 *   int            int
 *   Integer        Integer
 *   long           long
 *   Long           Long
 *   float          float
 *   Float          Float
 *   double         double
 *   Double         Double
 *   String         String
 *   String[]       StringArray (deprecated)
 *   List<String>   StringList
 *   List<String>   StringListDelim
 *   List<String>   StringListDelimDef
 *   List<String>   StringListAdjustDef
 *   List<Integer>  IntegerList
 *   List<Integer>  IntegerListDelim
 *   List<Double>   DoubleList
 *   Color          Color
 *   URL            Url
 *
 * There are also some add-ons to these set of macros.
 * If the user wants to pass an argument while retrieving property value from PropertiesHandler,
 * he/she can use the ARGUMENT suffix to these macros, as
 *
 *   JPROP_PROPERTY_REQUIRED_ARGUMENT(name, type, prop, propType, argument, description)
 *   JPROP_PROPERTY_OPTIONAL_ARGUMENT(name, type, prop, propType, argument, default, description)
 *
 * Note the extra parameter "argument" to the macro call.
 *
 * If the user wants to pass an argument and a default value while retrieving a property value from
 * PropertiesHandler, he/she can use the ARGUMENT_DEF suffix to these macros, as
 *
 *   JPROP_PROPERTY_OPTIONAL_ARGUMENT_DEF(name, type, prop, propType, argument, default, description)
 *
 * If the user wants a property to be defined as a string but to retrieve the property as a File(URL),
 * he/she can use FILE suffix as,
 *
 *   JPROP_PROPERTY_REQUIRED_FILE(name, type, prop, propType, argument, description)
 *   JPROP_PROPERTY_OPTIONAL_FILE(name, type, prop, propType, argument, default, description)
 *
 * These macros just have a gettor which uses Configuration to find the path of the
 * property string and returns an URL.
 *
 * If the user wants a property to be defined as a string which represents
 * a File name, and to assert the existence of the file, he/she can use CONFIG suffix as,
 *
 *   JPROP_PROPERTY_REQUIRED_CONFIG(name, type, prop, propType, argument, description)
 *   JPROP_PROPERTY_OPTIONAL_CONFIG(name, type, prop, propType, argument, default, description)
 *
 * These macros just have a gettor which uses Configuration to check
 * whether a file exists in the given string's name.
 *
 * BEWARE: You cannot use commas or parentheses in the description,
 *         since doing so will confuse the macro.
 *         And you need not specify dot "." before a property string,
 *         while specifying properties in each macro as ".statsPeriod" as this macro
 *         will concat the JPROP_PROPERTY_PREFIX and the property string you provide
 *         with a "." For e.g if JPROP_PROPERTY_PREFIX is "johnwick771981.guas.head" and
 *         property defined is "some" then this will be concat'ed as
 *         "johnwick771981.guas.head.some"
 *
 * The user also needs to define the following macros before including
 * this template:
 *
 *   JPROP_PROPERTIES      - the list of JPROP_PROPERTY_* fields
 *   JPROP_PROPERTY_PREFIX - the prefix for properties for this class
 *
 * We also use the macro JPROP_PROPERTY_PREFIX as a Logging namespace if the user
 * don't provide one using a macro JPROP_LOGGER_NAMESPACE.
 *
 * In JPROP_PROPERTY_* macros, the 'propType' is used to determine how to
 * read the property from the PropertiesHandler and how to turn it into a
 * string.  This is done via type-specific macros 'JPROP_GET_PROPERTY_propType'
 * and 'JPROP_TO_STRING_propType'.  Appropriate macros for all of the types
 * corresponding to methods in PropertiesHandler are predefined.  If you use
 * a non-standard type, you may need to define these macros yourself.
 *
 * For example, if a field is an enumeration called AnEnumType, then specify
 * AnEnumType as the propType and define macros similar to the following:
 *
 * #define JPROP_GET_PROPERTY_AnEnumType(prop)  *     AnEnumType.valueOf(AnEnumType.class, PropertiesHandler.getProperty(prop))
)
 *
 * #define JPROP_TO_STRING_AnEnumType(val)  *     val
l
 *
 * The following are the list of propTypes that are additionally supported:
 * 1) StringListDelim
 * 2) StringListDelimDef
 * 3) StringListAdjustDef
 * 4) StringListAdjustDelimDef
 *
 * User can pass a string of delimiters using these types while retrieving
 * property values. The second type allows the user to pass a default value to
 * be passed along with the delimiters. The third and the fourth types are used
 * if the user wants the default value to be adjusted with the property value
 * retrieved.
 *
 * For the last three types the user needs to use
 * JPROP_PROPERTY_OPTIONAL_ARGUMENT_DEF macro for passing delimiters and default value.
 *
 * As part of generating a properties class, this template generates a
 * method called "logProperties" which logs the values of each property
 * to a user-specified logger.  You can add custom code to this method
 * by defining JPROP_EXTRA_LOGGING_JAVA.
 */

/*
 * These are some useful macros that are stolen from gmacros.h.
 * Note that we're using the simple expansion for these which works
 * for an ANSI compliant C++ preprocessor (which is what we use).
 * If we changed our preprocessor, we may have to redefine these.
 */





/*
 * The _PREJAVA_BEGIN/END_JAVADOC macros are special macros built into
 * desjavac.  They allow us to generate the opening and closing comment
 * tags for JavaDoc comments, since that's not normally possible with
 * the macro preprocessor.  We use them to create a macro that wraps some
 * text in order to generate a JavaDoc comment.
 */


/*
 * As mentioned above, we pre-define various GET_PROPERTY_type macros.
 */
//# 203 "./src/java/johnwick771981/common/util/propertiesclass.h"
/*
 * As mentioned above, we pre-define various TO_STRING_type macros.
 */
//# 231 "./src/java/johnwick771981/common/util/propertiesclass.h"
/*
 * These macros generate the class member fields.
 */
//# 256 "./src/java/johnwick771981/common/util/propertiesclass.h"
/*
 * These macros generate the static initializer for each member.
 */
//# 267 "./src/java/johnwick771981/common/util/propertiesclass.h"
/*
 * Macro to pass an additional argument while retrieving property from
 * PropertiesHandler.
 */
//# 293 "./src/java/johnwick771981/common/util/propertiesclass.h"
/*
 * Macro to pass an additional argument while retrieving property from
 * PropertiesHandler.
 */
//# 310 "./src/java/johnwick771981/common/util/propertiesclass.h"
/*
 * Macro to pass an argument and a default value while retrieving
 * property from PropertiesHandler.
 */
//# 326 "./src/java/johnwick771981/common/util/propertiesclass.h"
/*
 * These macros generate the gettor for each property.
 */
//# 339 "./src/java/johnwick771981/common/util/propertiesclass.h"
/*
 * Macro to define gettor which uses Configuration to get the URL of the
 * given property value.
 */







/*
 * Macro to define gettor which uses Configuration to check the existence
 * of a file in the name of the given property value.
 */
//# 380 "./src/java/johnwick771981/common/util/propertiesclass.h"
/*
 * These macros generate the pretty log message for each field.
 * They expect that 'logger' and 'level' are available in the scope.
 */
//# 404 "./src/java/johnwick771981/common/util/propertiesclass.h"
/*
 * ======================== The Class Template ===========================
 */


    /* ********************** Class Members ******************** */

    /*
     * Generate the various class members via MAKE_MEMBER.
     */
//# 424 "./src/java/johnwick771981/common/util/propertiesclass.h"
    /** Size of the pool holding ByteBuffers of 32 bytes capacity. */ 
 private static final int our32BytesPoolSize; 
 /** Size of the pool holding ByteBuffers of 64 bytes capacity. */ 
 private static final int our64BytesPoolSize; 
 /** Size of the pool holding ByteBuffers of 128 bytes capacity. */ 
 private static final int our128BytesPoolSize; 
 /** Size of the pool holding ByteBuffers of 256 bytes capacity. */ 
 private static final int our256BytesPoolSize; 
 /** Size of the pool holding ByteBuffers of 512 bytes capacity. */ 
 private static final int our512BytesPoolSize; 
 /** Size of the pool holding ByteBuffers of 1024 bytes capacity. */ 
 private static final int our1024BytesPoolSize; 
 /** Size of the pool holding ByteBuffers of 2048 bytes capacity. */ 
 private static final int our2048BytesPoolSize; 
 /** Size of the pool holding ByteBuffers of 4096 bytes capacity. */ 
 private static final int our4096BytesPoolSize; 
 /** Size of the pool holding ByteBuffers of 64K bytes capacity. */ 
 private static final int our64KBytesPoolSize; 
 /** Size of the pool holding ByteBuffers of 128K bytes capacity. */ 
 private static final int our128KBytesPoolSize; 
 /** Size of the pool holding ByteBuffers of 256K bytes capacity. */ 
 private static final int our256KBytesPoolSize; 
 /** Size of the pool holding ByteBuffers of 512K bytes capacity. */ 
 private static final int our512KBytesPoolSize; 
 /** Size of the pool holding ByteBuffers of 1MB capacity. */ 
 private static final int our1MBytesPoolSize; 

//# 436 "./src/java/johnwick771981/common/util/propertiesclass.h"
    /*
     * Define a Logger for this class based on the Logger namespace given by user.
     * If its not given, use the property prefix as the namespace.
     */




    /** Logger */
    private static final java.util.logging.Logger LOG = johnwick771981.common.util.LogFactory.getLogger("johnwick771981.smart.swift.byteBufferPool");


    /*
     * Generate the static initializer via MAKE_INIT.
     */
    static {
//# 462 "./src/java/johnwick771981/common/util/propertiesclass.h"
        try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift.byteBufferPool" + "." + "32BytesPoolSize")) { 
 our32BytesPoolSize = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift.byteBufferPool" + "." + "32BytesPoolSize"); } 
 else { 
 our32BytesPoolSize = 500; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift.byteBufferPool" + "." + "64BytesPoolSize")) { 
 our64BytesPoolSize = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift.byteBufferPool" + "." + "64BytesPoolSize"); } 
 else { 
 our64BytesPoolSize = 50000; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift.byteBufferPool" + "." + "128BytesPoolSize")) { 
 our128BytesPoolSize = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift.byteBufferPool" + "." + "128BytesPoolSize"); } 
 else { 
 our128BytesPoolSize = 50000; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift.byteBufferPool" + "." + "256BytesPoolSize")) { 
 our256BytesPoolSize = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift.byteBufferPool" + "." + "256BytesPoolSize"); } 
 else { 
 our256BytesPoolSize = 1000; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift.byteBufferPool" + "." + "512BytesPoolSize")) { 
 our512BytesPoolSize = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift.byteBufferPool" + "." + "512BytesPoolSize"); } 
 else { 
 our512BytesPoolSize = 1000; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift.byteBufferPool" + "." + "1024BytesPoolSize")) { 
 our1024BytesPoolSize = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift.byteBufferPool" + "." + "1024BytesPoolSize"); } 
 else { 
 our1024BytesPoolSize = 1000; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift.byteBufferPool" + "." + "2048BytesPoolSize")) { 
 our2048BytesPoolSize = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift.byteBufferPool" + "." + "2048BytesPoolSize"); } 
 else { 
 our2048BytesPoolSize = 200; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift.byteBufferPool" + "." + "4096BytesPoolSize")) { 
 our4096BytesPoolSize = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift.byteBufferPool" + "." + "4096BytesPoolSize"); } 
 else { 
 our4096BytesPoolSize = 200; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift.byteBufferPool" + "." + "64KBytesPoolSize")) { 
 our64KBytesPoolSize = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift.byteBufferPool" + "." + "64KBytesPoolSize"); } 
 else { 
 our64KBytesPoolSize = 5; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift.byteBufferPool" + "." + "128KBytesPoolSize")) { 
 our128KBytesPoolSize = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift.byteBufferPool" + "." + "128KBytesPoolSize"); } 
 else { 
 our128KBytesPoolSize = 2; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift.byteBufferPool" + "." + "256KBytesPoolSize")) { 
 our256KBytesPoolSize = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift.byteBufferPool" + "." + "256KBytesPoolSize"); } 
 else { 
 our256KBytesPoolSize = 2; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift.byteBufferPool" + "." + "512KBytesPoolSize")) { 
 our512KBytesPoolSize = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift.byteBufferPool" + "." + "512KBytesPoolSize"); } 
 else { 
 our512KBytesPoolSize = 2; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 
 try { 
 if (PropertiesHandler.hasProperty("johnwick771981.smart.swift.byteBufferPool" + "." + "1MBytesPoolSize")) { 
 our1MBytesPoolSize = PropertiesHandler.getIntegerProperty("johnwick771981.smart.swift.byteBufferPool" + "." + "1MBytesPoolSize"); } 
 else { 
 our1MBytesPoolSize = 2; 
 } 
 } catch (johnwick771981.common.util.PropertyException pe) { LOG.severe("Property Exception: " + pe.getMessage()); throw new johnwick771981.common.util.ConfigurationError(pe); } 

//# 473 "./src/java/johnwick771981/common/util/propertiesclass.h"
    }


    /* ********************** Class Methods ******************** */

    /*
     * Generate the various gettor methods via MAKE_GETTOR.
     */
//# 491 "./src/java/johnwick771981/common/util/propertiesclass.h"
    /** Size of the pool holding ByteBuffers of 32 bytes capacity. */ 
 public static int get32BytesPoolSize() { return our32BytesPoolSize; } 
 
 /** Size of the pool holding ByteBuffers of 64 bytes capacity. */ 
 public static int get64BytesPoolSize() { return our64BytesPoolSize; } 
 
 /** Size of the pool holding ByteBuffers of 128 bytes capacity. */ 
 public static int get128BytesPoolSize() { return our128BytesPoolSize; } 
 
 /** Size of the pool holding ByteBuffers of 256 bytes capacity. */ 
 public static int get256BytesPoolSize() { return our256BytesPoolSize; } 
 
 /** Size of the pool holding ByteBuffers of 512 bytes capacity. */ 
 public static int get512BytesPoolSize() { return our512BytesPoolSize; } 
 
 /** Size of the pool holding ByteBuffers of 1024 bytes capacity. */ 
 public static int get1024BytesPoolSize() { return our1024BytesPoolSize; } 
 
 /** Size of the pool holding ByteBuffers of 2048 bytes capacity. */ 
 public static int get2048BytesPoolSize() { return our2048BytesPoolSize; } 
 
 /** Size of the pool holding ByteBuffers of 4096 bytes capacity. */ 
 public static int get4096BytesPoolSize() { return our4096BytesPoolSize; } 
 
 /** Size of the pool holding ByteBuffers of 64K bytes capacity. */ 
 public static int get64KBytesPoolSize() { return our64KBytesPoolSize; } 
 
 /** Size of the pool holding ByteBuffers of 128K bytes capacity. */ 
 public static int get128KBytesPoolSize() { return our128KBytesPoolSize; } 
 
 /** Size of the pool holding ByteBuffers of 256K bytes capacity. */ 
 public static int get256KBytesPoolSize() { return our256KBytesPoolSize; } 
 
 /** Size of the pool holding ByteBuffers of 512K bytes capacity. */ 
 public static int get512KBytesPoolSize() { return our512KBytesPoolSize; } 
 
 /** Size of the pool holding ByteBuffers of 1MB capacity. */ 
 public static int get1MBytesPoolSize() { return our1MBytesPoolSize; } 
 

//# 503 "./src/java/johnwick771981/common/util/propertiesclass.h"
    /* ********************** Pretty Printing ******************** */

    /**
     * Log all property settings to the given logger at the given level.
     */
    public static void logProperties(java.util.logging.Logger logger,
                                     java.util.logging.Level level)
    {
//# 521 "./src/java/johnwick771981/common/util/propertiesclass.h"
        logger.log(level, "32BytesPoolSize" + ": " + our32BytesPoolSize); 
 logger.log(level, "64BytesPoolSize" + ": " + our64BytesPoolSize); 
 logger.log(level, "128BytesPoolSize" + ": " + our128BytesPoolSize); 
 logger.log(level, "256BytesPoolSize" + ": " + our256BytesPoolSize); 
 logger.log(level, "512BytesPoolSize" + ": " + our512BytesPoolSize); 
 logger.log(level, "1024BytesPoolSize" + ": " + our1024BytesPoolSize); 
 logger.log(level, "2048BytesPoolSize" + ": " + our2048BytesPoolSize); 
 logger.log(level, "4096BytesPoolSize" + ": " + our4096BytesPoolSize); 
 logger.log(level, "64KBytesPoolSize" + ": " + our64KBytesPoolSize); 
 logger.log(level, "128KBytesPoolSize" + ": " + our128KBytesPoolSize); 
 logger.log(level, "256KBytesPoolSize" + ": " + our256KBytesPoolSize); 
 logger.log(level, "512KBytesPoolSize" + ": " + our512KBytesPoolSize); 
 logger.log(level, "1MBytesPoolSize" + ": " + our1MBytesPoolSize); 

//# 536 "./src/java/johnwick771981/common/util/propertiesclass.h"
    }
//# 80 "src/java/johnwick771981/smart/swift/ByteBufferPoolProperties.prejava" 2

}
