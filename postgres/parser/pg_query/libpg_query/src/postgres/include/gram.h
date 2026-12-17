/* A Bison parser, made by GNU Bison 3.8.2.  */

/* Bison interface for Yacc-like parsers in C

   Copyright (C) 1984, 1989-1990, 2000-2015, 2018-2021 Free Software Foundation,
   Inc.

   This program is free software: you can redistribute it and/or modify
   it under the terms of the GNU General Public License as published by
   the Free Software Foundation, either version 3 of the License, or
   (at your option) any later version.

   This program is distributed in the hope that it will be useful,
   but WITHOUT ANY WARRANTY; without even the implied warranty of
   MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
   GNU General Public License for more details.

   You should have received a copy of the GNU General Public License
   along with this program.  If not, see <https://www.gnu.org/licenses/>.  */

/* As a special exception, you may create a larger work that contains
   part or all of the Bison parser skeleton and distribute that work
   under terms of your choice, so long as that work isn't itself a
   parser generator using the skeleton or a modified version thereof
   as a parser skeleton.  Alternatively, if you modify or redistribute
   the parser skeleton itself, you may (at your option) remove this
   special exception, which will cause the skeleton and the resulting
   Bison output files to be licensed under the GNU General Public
   License without this special exception.

   This special exception was added by the Free Software Foundation in
   version 2.2 of Bison.  */

/* DO NOT RELY ON FEATURES THAT ARE NOT DOCUMENTED in the manual,
   especially those whose name start with YY_ or yy_.  They are
   private implementation details that can be changed or removed.  */

#ifndef YY_BASE_YY_GRAM_H_INCLUDED
# define YY_BASE_YY_GRAM_H_INCLUDED
/* Debug traces.  */
#ifndef YYDEBUG
# define YYDEBUG 0
#endif
#if YYDEBUG
extern int base_yydebug;
#endif

/* Token kinds.  */
#ifndef YYTOKENTYPE
# define YYTOKENTYPE
  enum yytokentype
  {
    YYEMPTY = -2,
    YYEOF = 0,                     /* "end of file"  */
    YYerror = 256,                 /* error  */
    YYUNDEF = 257,                 /* "invalid token"  */
    IDENT = 258,                   /* IDENT  */
    UIDENT = 259,                  /* UIDENT  */
    FCONST = 260,                  /* FCONST  */
    SCONST = 261,                  /* SCONST  */
    USCONST = 262,                 /* USCONST  */
    BCONST = 263,                  /* BCONST  */
    XCONST = 264,                  /* XCONST  */
    Op = 265,                      /* Op  */
    ICONST = 266,                  /* ICONST  */
    PARAM = 267,                   /* PARAM  */
    TYPECAST = 268,                /* TYPECAST  */
    DOT_DOT = 269,                 /* DOT_DOT  */
    COLON_EQUALS = 270,            /* COLON_EQUALS  */
    EQUALS_GREATER = 271,          /* EQUALS_GREATER  */
    LESS_EQUALS = 272,             /* LESS_EQUALS  */
    GREATER_EQUALS = 273,          /* GREATER_EQUALS  */
    NOT_EQUALS = 274,              /* NOT_EQUALS  */
    SQL_COMMENT = 275,             /* SQL_COMMENT  */
    C_COMMENT = 276,               /* C_COMMENT  */
    ABORT_P = 277,                 /* ABORT_P  */
    ABSENT = 278,                  /* ABSENT  */
    ABSOLUTE_P = 279,              /* ABSOLUTE_P  */
    ACCESS = 280,                  /* ACCESS  */
    ACTION = 281,                  /* ACTION  */
    ADD_P = 282,                   /* ADD_P  */
    ADMIN = 283,                   /* ADMIN  */
    AFTER = 284,                   /* AFTER  */
    AGGREGATE = 285,               /* AGGREGATE  */
    ALL = 286,                     /* ALL  */
    ALSO = 287,                    /* ALSO  */
    ALTER = 288,                   /* ALTER  */
    ALWAYS = 289,                  /* ALWAYS  */
    ANALYSE = 290,                 /* ANALYSE  */
    ANALYZE = 291,                 /* ANALYZE  */
    AND = 292,                     /* AND  */
    ANY = 293,                     /* ANY  */
    ARRAY = 294,                   /* ARRAY  */
    AS = 295,                      /* AS  */
    ASC = 296,                     /* ASC  */
    ASENSITIVE = 297,              /* ASENSITIVE  */
    ASSERTION = 298,               /* ASSERTION  */
    ASSIGNMENT = 299,              /* ASSIGNMENT  */
    ASYMMETRIC = 300,              /* ASYMMETRIC  */
    ATOMIC = 301,                  /* ATOMIC  */
    AT = 302,                      /* AT  */
    ATTACH = 303,                  /* ATTACH  */
    ATTRIBUTE = 304,               /* ATTRIBUTE  */
    AUTHORIZATION = 305,           /* AUTHORIZATION  */
    BACKWARD = 306,                /* BACKWARD  */
    BEFORE = 307,                  /* BEFORE  */
    BEGIN_P = 308,                 /* BEGIN_P  */
    BETWEEN = 309,                 /* BETWEEN  */
    BIGINT = 310,                  /* BIGINT  */
    BINARY = 311,                  /* BINARY  */
    BIT = 312,                     /* BIT  */
    BOOLEAN_P = 313,               /* BOOLEAN_P  */
    BOTH = 314,                    /* BOTH  */
    BREADTH = 315,                 /* BREADTH  */
    BY = 316,                      /* BY  */
    CACHE = 317,                   /* CACHE  */
    CALL = 318,                    /* CALL  */
    CALLED = 319,                  /* CALLED  */
    CASCADE = 320,                 /* CASCADE  */
    CASCADED = 321,                /* CASCADED  */
    CASE = 322,                    /* CASE  */
    CAST = 323,                    /* CAST  */
    CATALOG_P = 324,               /* CATALOG_P  */
    CHAIN = 325,                   /* CHAIN  */
    CHAR_P = 326,                  /* CHAR_P  */
    CHARACTER = 327,               /* CHARACTER  */
    CHARACTERISTICS = 328,         /* CHARACTERISTICS  */
    CHECK = 329,                   /* CHECK  */
    CHECKPOINT = 330,              /* CHECKPOINT  */
    CLASS = 331,                   /* CLASS  */
    CLOSE = 332,                   /* CLOSE  */
    CLUSTER = 333,                 /* CLUSTER  */
    COALESCE = 334,                /* COALESCE  */
    COLLATE = 335,                 /* COLLATE  */
    COLLATION = 336,               /* COLLATION  */
    COLUMN = 337,                  /* COLUMN  */
    COLUMNS = 338,                 /* COLUMNS  */
    COMMENT = 339,                 /* COMMENT  */
    COMMENTS = 340,                /* COMMENTS  */
    COMMIT = 341,                  /* COMMIT  */
    COMMITTED = 342,               /* COMMITTED  */
    COMPRESSION = 343,             /* COMPRESSION  */
    CONCURRENTLY = 344,            /* CONCURRENTLY  */
    CONDITIONAL = 345,             /* CONDITIONAL  */
    CONFIGURATION = 346,           /* CONFIGURATION  */
    CONFLICT = 347,                /* CONFLICT  */
    CONNECTION = 348,              /* CONNECTION  */
    CONSTRAINT = 349,              /* CONSTRAINT  */
    CONSTRAINTS = 350,             /* CONSTRAINTS  */
    CONTENT_P = 351,               /* CONTENT_P  */
    CONTINUE_P = 352,              /* CONTINUE_P  */
    CONVERSION_P = 353,            /* CONVERSION_P  */
    COPY = 354,                    /* COPY  */
    COST = 355,                    /* COST  */
    CREATE = 356,                  /* CREATE  */
    CROSS = 357,                   /* CROSS  */
    CSV = 358,                     /* CSV  */
    CUBE = 359,                    /* CUBE  */
    CURRENT_P = 360,               /* CURRENT_P  */
    CURRENT_CATALOG = 361,         /* CURRENT_CATALOG  */
    CURRENT_DATE = 362,            /* CURRENT_DATE  */
    CURRENT_ROLE = 363,            /* CURRENT_ROLE  */
    CURRENT_SCHEMA = 364,          /* CURRENT_SCHEMA  */
    CURRENT_TIME = 365,            /* CURRENT_TIME  */
    CURRENT_TIMESTAMP = 366,       /* CURRENT_TIMESTAMP  */
    CURRENT_USER = 367,            /* CURRENT_USER  */
    CURSOR = 368,                  /* CURSOR  */
    CYCLE = 369,                   /* CYCLE  */
    DATA_P = 370,                  /* DATA_P  */
    DATABASE = 371,                /* DATABASE  */
    DAY_P = 372,                   /* DAY_P  */
    DEALLOCATE = 373,              /* DEALLOCATE  */
    DEC = 374,                     /* DEC  */
    DECIMAL_P = 375,               /* DECIMAL_P  */
    DECLARE = 376,                 /* DECLARE  */
    DEFAULT = 377,                 /* DEFAULT  */
    DEFAULTS = 378,                /* DEFAULTS  */
    DEFERRABLE = 379,              /* DEFERRABLE  */
    DEFERRED = 380,                /* DEFERRED  */
    DEFINER = 381,                 /* DEFINER  */
    DELETE_P = 382,                /* DELETE_P  */
    DELIMITER = 383,               /* DELIMITER  */
    DELIMITERS = 384,              /* DELIMITERS  */
    DEPENDS = 385,                 /* DEPENDS  */
    DEPTH = 386,                   /* DEPTH  */
    DESC = 387,                    /* DESC  */
    DETACH = 388,                  /* DETACH  */
    DICTIONARY = 389,              /* DICTIONARY  */
    DISABLE_P = 390,               /* DISABLE_P  */
    DISCARD = 391,                 /* DISCARD  */
    DISTINCT = 392,                /* DISTINCT  */
    DO = 393,                      /* DO  */
    DOCUMENT_P = 394,              /* DOCUMENT_P  */
    DOMAIN_P = 395,                /* DOMAIN_P  */
    DOUBLE_P = 396,                /* DOUBLE_P  */
    DROP = 397,                    /* DROP  */
    EACH = 398,                    /* EACH  */
    ELSE = 399,                    /* ELSE  */
    EMPTY_P = 400,                 /* EMPTY_P  */
    ENABLE_P = 401,                /* ENABLE_P  */
    ENCODING = 402,                /* ENCODING  */
    ENCRYPTED = 403,               /* ENCRYPTED  */
    END_P = 404,                   /* END_P  */
    ENFORCED = 405,                /* ENFORCED  */
    ENUM_P = 406,                  /* ENUM_P  */
    ERROR_P = 407,                 /* ERROR_P  */
    ESCAPE = 408,                  /* ESCAPE  */
    EVENT = 409,                   /* EVENT  */
    EXCEPT = 410,                  /* EXCEPT  */
    EXCLUDE = 411,                 /* EXCLUDE  */
    EXCLUDING = 412,               /* EXCLUDING  */
    EXCLUSIVE = 413,               /* EXCLUSIVE  */
    EXECUTE = 414,                 /* EXECUTE  */
    EXISTS = 415,                  /* EXISTS  */
    EXPLAIN = 416,                 /* EXPLAIN  */
    EXPRESSION = 417,              /* EXPRESSION  */
    EXTENSION = 418,               /* EXTENSION  */
    EXTERNAL = 419,                /* EXTERNAL  */
    EXTRACT = 420,                 /* EXTRACT  */
    FALSE_P = 421,                 /* FALSE_P  */
    FAMILY = 422,                  /* FAMILY  */
    FETCH = 423,                   /* FETCH  */
    FILTER = 424,                  /* FILTER  */
    FINALIZE = 425,                /* FINALIZE  */
    FIRST_P = 426,                 /* FIRST_P  */
    FLOAT_P = 427,                 /* FLOAT_P  */
    FOLLOWING = 428,               /* FOLLOWING  */
    FOR = 429,                     /* FOR  */
    FORCE = 430,                   /* FORCE  */
    FOREIGN = 431,                 /* FOREIGN  */
    FORMAT = 432,                  /* FORMAT  */
    FORWARD = 433,                 /* FORWARD  */
    FREEZE = 434,                  /* FREEZE  */
    FROM = 435,                    /* FROM  */
    FULL = 436,                    /* FULL  */
    FUNCTION = 437,                /* FUNCTION  */
    FUNCTIONS = 438,               /* FUNCTIONS  */
    GENERATED = 439,               /* GENERATED  */
    GLOBAL = 440,                  /* GLOBAL  */
    GRANT = 441,                   /* GRANT  */
    GRANTED = 442,                 /* GRANTED  */
    GREATEST = 443,                /* GREATEST  */
    GROUP_P = 444,                 /* GROUP_P  */
    GROUPING = 445,                /* GROUPING  */
    GROUPS = 446,                  /* GROUPS  */
    HANDLER = 447,                 /* HANDLER  */
    HAVING = 448,                  /* HAVING  */
    HEADER_P = 449,                /* HEADER_P  */
    HOLD = 450,                    /* HOLD  */
    HOUR_P = 451,                  /* HOUR_P  */
    IDENTITY_P = 452,              /* IDENTITY_P  */
    IF_P = 453,                    /* IF_P  */
    ILIKE = 454,                   /* ILIKE  */
    IMMEDIATE = 455,               /* IMMEDIATE  */
    IMMUTABLE = 456,               /* IMMUTABLE  */
    IMPLICIT_P = 457,              /* IMPLICIT_P  */
    IMPORT_P = 458,                /* IMPORT_P  */
    IN_P = 459,                    /* IN_P  */
    INCLUDE = 460,                 /* INCLUDE  */
    INCLUDING = 461,               /* INCLUDING  */
    INCREMENT = 462,               /* INCREMENT  */
    INDENT = 463,                  /* INDENT  */
    INDEX = 464,                   /* INDEX  */
    INDEXES = 465,                 /* INDEXES  */
    INHERIT = 466,                 /* INHERIT  */
    INHERITS = 467,                /* INHERITS  */
    INITIALLY = 468,               /* INITIALLY  */
    INLINE_P = 469,                /* INLINE_P  */
    INNER_P = 470,                 /* INNER_P  */
    INOUT = 471,                   /* INOUT  */
    INPUT_P = 472,                 /* INPUT_P  */
    INSENSITIVE = 473,             /* INSENSITIVE  */
    INSERT = 474,                  /* INSERT  */
    INSTEAD = 475,                 /* INSTEAD  */
    INT_P = 476,                   /* INT_P  */
    INTEGER = 477,                 /* INTEGER  */
    INTERSECT = 478,               /* INTERSECT  */
    INTERVAL = 479,                /* INTERVAL  */
    INTO = 480,                    /* INTO  */
    INVOKER = 481,                 /* INVOKER  */
    IS = 482,                      /* IS  */
    ISNULL = 483,                  /* ISNULL  */
    ISOLATION = 484,               /* ISOLATION  */
    JOIN = 485,                    /* JOIN  */
    JSON = 486,                    /* JSON  */
    JSON_ARRAY = 487,              /* JSON_ARRAY  */
    JSON_ARRAYAGG = 488,           /* JSON_ARRAYAGG  */
    JSON_EXISTS = 489,             /* JSON_EXISTS  */
    JSON_OBJECT = 490,             /* JSON_OBJECT  */
    JSON_OBJECTAGG = 491,          /* JSON_OBJECTAGG  */
    JSON_QUERY = 492,              /* JSON_QUERY  */
    JSON_SCALAR = 493,             /* JSON_SCALAR  */
    JSON_SERIALIZE = 494,          /* JSON_SERIALIZE  */
    JSON_TABLE = 495,              /* JSON_TABLE  */
    JSON_VALUE = 496,              /* JSON_VALUE  */
    KEEP = 497,                    /* KEEP  */
    KEY = 498,                     /* KEY  */
    KEYS = 499,                    /* KEYS  */
    LABEL = 500,                   /* LABEL  */
    LANGUAGE = 501,                /* LANGUAGE  */
    LARGE_P = 502,                 /* LARGE_P  */
    LAST_P = 503,                  /* LAST_P  */
    LATERAL_P = 504,               /* LATERAL_P  */
    LEADING = 505,                 /* LEADING  */
    LEAKPROOF = 506,               /* LEAKPROOF  */
    LEAST = 507,                   /* LEAST  */
    LEFT = 508,                    /* LEFT  */
    LEVEL = 509,                   /* LEVEL  */
    LIKE = 510,                    /* LIKE  */
    LIMIT = 511,                   /* LIMIT  */
    LISTEN = 512,                  /* LISTEN  */
    LOAD = 513,                    /* LOAD  */
    LOCAL = 514,                   /* LOCAL  */
    LOCALTIME = 515,               /* LOCALTIME  */
    LOCALTIMESTAMP = 516,          /* LOCALTIMESTAMP  */
    LOCATION = 517,                /* LOCATION  */
    LOCK_P = 518,                  /* LOCK_P  */
    LOCKED = 519,                  /* LOCKED  */
    LOGGED = 520,                  /* LOGGED  */
    MAPPING = 521,                 /* MAPPING  */
    MATCH = 522,                   /* MATCH  */
    MATCHED = 523,                 /* MATCHED  */
    MATERIALIZED = 524,            /* MATERIALIZED  */
    MAXVALUE = 525,                /* MAXVALUE  */
    MERGE = 526,                   /* MERGE  */
    MERGE_ACTION = 527,            /* MERGE_ACTION  */
    METHOD = 528,                  /* METHOD  */
    MINUTE_P = 529,                /* MINUTE_P  */
    MINVALUE = 530,                /* MINVALUE  */
    MODE = 531,                    /* MODE  */
    MONTH_P = 532,                 /* MONTH_P  */
    MOVE = 533,                    /* MOVE  */
    NAME_P = 534,                  /* NAME_P  */
    NAMES = 535,                   /* NAMES  */
    NATIONAL = 536,                /* NATIONAL  */
    NATURAL = 537,                 /* NATURAL  */
    NCHAR = 538,                   /* NCHAR  */
    NESTED = 539,                  /* NESTED  */
    NEW = 540,                     /* NEW  */
    NEXT = 541,                    /* NEXT  */
    NFC = 542,                     /* NFC  */
    NFD = 543,                     /* NFD  */
    NFKC = 544,                    /* NFKC  */
    NFKD = 545,                    /* NFKD  */
    NO = 546,                      /* NO  */
    NONE = 547,                    /* NONE  */
    NORMALIZE = 548,               /* NORMALIZE  */
    NORMALIZED = 549,              /* NORMALIZED  */
    NOT = 550,                     /* NOT  */
    NOTHING = 551,                 /* NOTHING  */
    NOTIFY = 552,                  /* NOTIFY  */
    NOTNULL = 553,                 /* NOTNULL  */
    NOWAIT = 554,                  /* NOWAIT  */
    NULL_P = 555,                  /* NULL_P  */
    NULLIF = 556,                  /* NULLIF  */
    NULLS_P = 557,                 /* NULLS_P  */
    NUMERIC = 558,                 /* NUMERIC  */
    OBJECT_P = 559,                /* OBJECT_P  */
    OBJECTS_P = 560,               /* OBJECTS_P  */
    OF = 561,                      /* OF  */
    OFF = 562,                     /* OFF  */
    OFFSET = 563,                  /* OFFSET  */
    OIDS = 564,                    /* OIDS  */
    OLD = 565,                     /* OLD  */
    OMIT = 566,                    /* OMIT  */
    ON = 567,                      /* ON  */
    ONLY = 568,                    /* ONLY  */
    OPERATOR = 569,                /* OPERATOR  */
    OPTION = 570,                  /* OPTION  */
    OPTIONS = 571,                 /* OPTIONS  */
    OR = 572,                      /* OR  */
    ORDER = 573,                   /* ORDER  */
    ORDINALITY = 574,              /* ORDINALITY  */
    OTHERS = 575,                  /* OTHERS  */
    OUT_P = 576,                   /* OUT_P  */
    OUTER_P = 577,                 /* OUTER_P  */
    OVER = 578,                    /* OVER  */
    OVERLAPS = 579,                /* OVERLAPS  */
    OVERLAY = 580,                 /* OVERLAY  */
    OVERRIDING = 581,              /* OVERRIDING  */
    OWNED = 582,                   /* OWNED  */
    OWNER = 583,                   /* OWNER  */
    PARALLEL = 584,                /* PARALLEL  */
    PARAMETER = 585,               /* PARAMETER  */
    PARSER = 586,                  /* PARSER  */
    PARTIAL = 587,                 /* PARTIAL  */
    PARTITION = 588,               /* PARTITION  */
    PASSING = 589,                 /* PASSING  */
    PASSWORD = 590,                /* PASSWORD  */
    PATH = 591,                    /* PATH  */
    PERIOD = 592,                  /* PERIOD  */
    PLACING = 593,                 /* PLACING  */
    PLAN = 594,                    /* PLAN  */
    PLANS = 595,                   /* PLANS  */
    POLICY = 596,                  /* POLICY  */
    POSITION = 597,                /* POSITION  */
    PRECEDING = 598,               /* PRECEDING  */
    PRECISION = 599,               /* PRECISION  */
    PRESERVE = 600,                /* PRESERVE  */
    PREPARE = 601,                 /* PREPARE  */
    PREPARED = 602,                /* PREPARED  */
    PRIMARY = 603,                 /* PRIMARY  */
    PRIOR = 604,                   /* PRIOR  */
    PRIVILEGES = 605,              /* PRIVILEGES  */
    PROCEDURAL = 606,              /* PROCEDURAL  */
    PROCEDURE = 607,               /* PROCEDURE  */
    PROCEDURES = 608,              /* PROCEDURES  */
    PROGRAM = 609,                 /* PROGRAM  */
    PUBLICATION = 610,             /* PUBLICATION  */
    QUOTE = 611,                   /* QUOTE  */
    QUOTES = 612,                  /* QUOTES  */
    RANGE = 613,                   /* RANGE  */
    READ = 614,                    /* READ  */
    REAL = 615,                    /* REAL  */
    REASSIGN = 616,                /* REASSIGN  */
    RECURSIVE = 617,               /* RECURSIVE  */
    REF_P = 618,                   /* REF_P  */
    REFERENCES = 619,              /* REFERENCES  */
    REFERENCING = 620,             /* REFERENCING  */
    REFRESH = 621,                 /* REFRESH  */
    REINDEX = 622,                 /* REINDEX  */
    RELATIVE_P = 623,              /* RELATIVE_P  */
    RELEASE = 624,                 /* RELEASE  */
    RENAME = 625,                  /* RENAME  */
    REPEATABLE = 626,              /* REPEATABLE  */
    REPLACE = 627,                 /* REPLACE  */
    REPLICA = 628,                 /* REPLICA  */
    RESET = 629,                   /* RESET  */
    RESTART = 630,                 /* RESTART  */
    RESTRICT = 631,                /* RESTRICT  */
    RETURN = 632,                  /* RETURN  */
    RETURNING = 633,               /* RETURNING  */
    RETURNS = 634,                 /* RETURNS  */
    REVOKE = 635,                  /* REVOKE  */
    RIGHT = 636,                   /* RIGHT  */
    ROLE = 637,                    /* ROLE  */
    ROLLBACK = 638,                /* ROLLBACK  */
    ROLLUP = 639,                  /* ROLLUP  */
    ROUTINE = 640,                 /* ROUTINE  */
    ROUTINES = 641,                /* ROUTINES  */
    ROW = 642,                     /* ROW  */
    ROWS = 643,                    /* ROWS  */
    RULE = 644,                    /* RULE  */
    SAVEPOINT = 645,               /* SAVEPOINT  */
    SCALAR = 646,                  /* SCALAR  */
    SCHEMA = 647,                  /* SCHEMA  */
    SCHEMAS = 648,                 /* SCHEMAS  */
    SCROLL = 649,                  /* SCROLL  */
    SEARCH = 650,                  /* SEARCH  */
    SECOND_P = 651,                /* SECOND_P  */
    SECURITY = 652,                /* SECURITY  */
    SELECT = 653,                  /* SELECT  */
    SEQUENCE = 654,                /* SEQUENCE  */
    SEQUENCES = 655,               /* SEQUENCES  */
    SERIALIZABLE = 656,            /* SERIALIZABLE  */
    SERVER = 657,                  /* SERVER  */
    SESSION = 658,                 /* SESSION  */
    SESSION_USER = 659,            /* SESSION_USER  */
    SET = 660,                     /* SET  */
    SETS = 661,                    /* SETS  */
    SETOF = 662,                   /* SETOF  */
    SHARE = 663,                   /* SHARE  */
    SHOW = 664,                    /* SHOW  */
    SIMILAR = 665,                 /* SIMILAR  */
    SIMPLE = 666,                  /* SIMPLE  */
    SKIP = 667,                    /* SKIP  */
    SMALLINT = 668,                /* SMALLINT  */
    SNAPSHOT = 669,                /* SNAPSHOT  */
    SOME = 670,                    /* SOME  */
    SOURCE = 671,                  /* SOURCE  */
    SQL_P = 672,                   /* SQL_P  */
    STABLE = 673,                  /* STABLE  */
    STANDALONE_P = 674,            /* STANDALONE_P  */
    START = 675,                   /* START  */
    STATEMENT = 676,               /* STATEMENT  */
    STATISTICS = 677,              /* STATISTICS  */
    STDIN = 678,                   /* STDIN  */
    STDOUT = 679,                  /* STDOUT  */
    STORAGE = 680,                 /* STORAGE  */
    STORED = 681,                  /* STORED  */
    STRICT_P = 682,                /* STRICT_P  */
    STRING_P = 683,                /* STRING_P  */
    STRIP_P = 684,                 /* STRIP_P  */
    SUBSCRIPTION = 685,            /* SUBSCRIPTION  */
    SUBSTRING = 686,               /* SUBSTRING  */
    SUPPORT = 687,                 /* SUPPORT  */
    SYMMETRIC = 688,               /* SYMMETRIC  */
    SYSID = 689,                   /* SYSID  */
    SYSTEM_P = 690,                /* SYSTEM_P  */
    SYSTEM_USER = 691,             /* SYSTEM_USER  */
    TABLE = 692,                   /* TABLE  */
    TABLES = 693,                  /* TABLES  */
    TABLESAMPLE = 694,             /* TABLESAMPLE  */
    TABLESPACE = 695,              /* TABLESPACE  */
    TARGET = 696,                  /* TARGET  */
    TEMP = 697,                    /* TEMP  */
    TEMPLATE = 698,                /* TEMPLATE  */
    TEMPORARY = 699,               /* TEMPORARY  */
    TEXT_P = 700,                  /* TEXT_P  */
    THEN = 701,                    /* THEN  */
    TIES = 702,                    /* TIES  */
    TIME = 703,                    /* TIME  */
    TIMESTAMP = 704,               /* TIMESTAMP  */
    TO = 705,                      /* TO  */
    TRAILING = 706,                /* TRAILING  */
    TRANSACTION = 707,             /* TRANSACTION  */
    TRANSFORM = 708,               /* TRANSFORM  */
    TREAT = 709,                   /* TREAT  */
    TRIGGER = 710,                 /* TRIGGER  */
    TRIM = 711,                    /* TRIM  */
    TRUE_P = 712,                  /* TRUE_P  */
    TRUNCATE = 713,                /* TRUNCATE  */
    TRUSTED = 714,                 /* TRUSTED  */
    TYPE_P = 715,                  /* TYPE_P  */
    TYPES_P = 716,                 /* TYPES_P  */
    UESCAPE = 717,                 /* UESCAPE  */
    UNBOUNDED = 718,               /* UNBOUNDED  */
    UNCONDITIONAL = 719,           /* UNCONDITIONAL  */
    UNCOMMITTED = 720,             /* UNCOMMITTED  */
    UNENCRYPTED = 721,             /* UNENCRYPTED  */
    UNION = 722,                   /* UNION  */
    UNIQUE = 723,                  /* UNIQUE  */
    UNKNOWN = 724,                 /* UNKNOWN  */
    UNLISTEN = 725,                /* UNLISTEN  */
    UNLOGGED = 726,                /* UNLOGGED  */
    UNTIL = 727,                   /* UNTIL  */
    UPDATE = 728,                  /* UPDATE  */
    USER = 729,                    /* USER  */
    USING = 730,                   /* USING  */
    VACUUM = 731,                  /* VACUUM  */
    VALID = 732,                   /* VALID  */
    VALIDATE = 733,                /* VALIDATE  */
    VALIDATOR = 734,               /* VALIDATOR  */
    VALUE_P = 735,                 /* VALUE_P  */
    VALUES = 736,                  /* VALUES  */
    VARCHAR = 737,                 /* VARCHAR  */
    VARIADIC = 738,                /* VARIADIC  */
    VARYING = 739,                 /* VARYING  */
    VERBOSE = 740,                 /* VERBOSE  */
    VERSION_P = 741,               /* VERSION_P  */
    VIEW = 742,                    /* VIEW  */
    VIEWS = 743,                   /* VIEWS  */
    VIRTUAL = 744,                 /* VIRTUAL  */
    VOLATILE = 745,                /* VOLATILE  */
    WHEN = 746,                    /* WHEN  */
    WHERE = 747,                   /* WHERE  */
    WHITESPACE_P = 748,            /* WHITESPACE_P  */
    WINDOW = 749,                  /* WINDOW  */
    WITH = 750,                    /* WITH  */
    WITHIN = 751,                  /* WITHIN  */
    WITHOUT = 752,                 /* WITHOUT  */
    WORK = 753,                    /* WORK  */
    WRAPPER = 754,                 /* WRAPPER  */
    WRITE = 755,                   /* WRITE  */
    XML_P = 756,                   /* XML_P  */
    XMLATTRIBUTES = 757,           /* XMLATTRIBUTES  */
    XMLCONCAT = 758,               /* XMLCONCAT  */
    XMLELEMENT = 759,              /* XMLELEMENT  */
    XMLEXISTS = 760,               /* XMLEXISTS  */
    XMLFOREST = 761,               /* XMLFOREST  */
    XMLNAMESPACES = 762,           /* XMLNAMESPACES  */
    XMLPARSE = 763,                /* XMLPARSE  */
    XMLPI = 764,                   /* XMLPI  */
    XMLROOT = 765,                 /* XMLROOT  */
    XMLSERIALIZE = 766,            /* XMLSERIALIZE  */
    XMLTABLE = 767,                /* XMLTABLE  */
    YEAR_P = 768,                  /* YEAR_P  */
    YES_P = 769,                   /* YES_P  */
    ZONE = 770,                    /* ZONE  */
    FORMAT_LA = 771,               /* FORMAT_LA  */
    NOT_LA = 772,                  /* NOT_LA  */
    NULLS_LA = 773,                /* NULLS_LA  */
    WITH_LA = 774,                 /* WITH_LA  */
    WITHOUT_LA = 775,              /* WITHOUT_LA  */
    MODE_TYPE_NAME = 776,          /* MODE_TYPE_NAME  */
    MODE_PLPGSQL_EXPR = 777,       /* MODE_PLPGSQL_EXPR  */
    MODE_PLPGSQL_ASSIGN1 = 778,    /* MODE_PLPGSQL_ASSIGN1  */
    MODE_PLPGSQL_ASSIGN2 = 779,    /* MODE_PLPGSQL_ASSIGN2  */
    MODE_PLPGSQL_ASSIGN3 = 780,    /* MODE_PLPGSQL_ASSIGN3  */
    UMINUS = 781                   /* UMINUS  */
  };
  typedef enum yytokentype yytoken_kind_t;
#endif

/* Value type.  */
#if ! defined YYSTYPE && ! defined YYSTYPE_IS_DECLARED
union YYSTYPE
{
#line 219 "gram.y"

	core_YYSTYPE core_yystype;
	/* these fields must match core_YYSTYPE: */
	int			ival;
	char	   *str;
	const char *keyword;

	char		chr;
	bool		boolean;
	JoinType	jtype;
	DropBehavior dbehavior;
	OnCommitAction oncommit;
	List	   *list;
	Node	   *node;
	ObjectType	objtype;
	TypeName   *typnam;
	FunctionParameter *fun_param;
	FunctionParameterMode fun_param_mode;
	ObjectWithArgs *objwithargs;
	DefElem	   *defelt;
	SortBy	   *sortby;
	WindowDef  *windef;
	JoinExpr   *jexpr;
	IndexElem  *ielem;
	StatsElem  *selem;
	Alias	   *alias;
	RangeVar   *range;
	IntoClause *into;
	WithClause *with;
	InferClause	*infer;
	OnConflictClause *onconflict;
	A_Indices  *aind;
	ResTarget  *target;
	struct PrivTarget *privtarget;
	AccessPriv *accesspriv;
	struct ImportQual *importqual;
	InsertStmt *istmt;
	VariableSetStmt *vsetstmt;
	PartitionElem *partelem;
	PartitionSpec *partspec;
	PartitionBoundSpec *partboundspec;
	RoleSpec   *rolespec;
	PublicationObjSpec *publicationobjectspec;
	struct SelectLimit *selectlimit;
	SetQuantifier setquantifier;
	struct GroupClause *groupclause;
	MergeMatchKind mergematch;
	MergeWhenClause *mergewhen;
	struct KeyActions *keyactions;
	struct KeyAction *keyaction;
	ReturningClause *retclause;
	ReturningOptionKind retoptionkind;

#line 644 "gram.h"

};
typedef union YYSTYPE YYSTYPE;
# define YYSTYPE_IS_TRIVIAL 1
# define YYSTYPE_IS_DECLARED 1
#endif

/* Location type.  */
#if ! defined YYLTYPE && ! defined YYLTYPE_IS_DECLARED
typedef struct YYLTYPE YYLTYPE;
struct YYLTYPE
{
  int first_line;
  int first_column;
  int last_line;
  int last_column;
};
# define YYLTYPE_IS_DECLARED 1
# define YYLTYPE_IS_TRIVIAL 1
#endif




int base_yyparse (core_yyscan_t yyscanner);


#endif /* !YY_BASE_YY_GRAM_H_INCLUDED  */
